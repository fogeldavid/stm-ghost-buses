"""Silver: expand the STM schedule into one row per bus trip per service date."""

from functools import reduce

from pyspark.sql import Window
from pyspark.sql import functions as F

from ghostbuses.silver import TIMEZONE

BUS = "3"  # GTFS route type. The live feeds only cover buses, so metro is left out.
WEEKDAYS = ("monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday")
MANIFEST_SCHEMA = (
    "version STRING, captured_date DATE, feed_start_date STRING, feed_end_date STRING, "
    "sha256 STRING"
)


def service_dates(spark, start, end):
    days = F.explode(F.sequence(F.lit(start).cast("date"), F.lit(end).cast("date")))
    return spark.range(1).select(days.alias("service_date"))


def version_per_date(dates, manifests):
    """Pick the schedule in effect on each date.

    That is the newest version saved on or before the date. Dates from before the first
    download use the earliest saved version that covers them.
    """
    covers = F.col("service_date").between(
        F.to_date("feed_start_date", "yyyyMMdd"), F.to_date("feed_end_date", "yyyyMMdd")
    )
    saved_in_time = F.col("captured_date") <= F.col("service_date")
    # Version names start with the time they were saved, so they sort by age.
    order = Window.partitionBy("service_date").orderBy(
        saved_in_time.desc(), F.when(saved_in_time, F.col("version")).desc(), F.col("version")
    )
    ranked = dates.join(manifests, covers).withColumn("rank", F.row_number().over(order))
    return ranked.where("rank = 1").select("service_date", "version")


def active_services(dates, calendar, calendar_dates):
    """Weekly pattern, minus removed dates (such as holidays), plus added dates."""
    keys = ["service_date", "version", "service_id"]
    weekday = F.lower(F.date_format("service_date", "EEEE"))
    runs = reduce(lambda a, b: a | b, [(weekday == day) & (F.col(day) == "1") for day in WEEKDAYS])
    in_season = F.col("service_date").between(
        F.to_date("start_date", "yyyyMMdd"), F.to_date("end_date", "yyyyMMdd")
    )
    weekly = dates.join(calendar, "version").where(runs & in_season).select(keys)

    exceptions = calendar_dates.withColumn("service_date", F.to_date("date", "yyyyMMdd"))
    exceptions = exceptions.join(dates, ["service_date", "version"])
    removed = exceptions.where("exception_type = '2'").select(keys)
    added = exceptions.where("exception_type = '1'").select(keys)
    return weekly.join(removed, keys, "left_anti").unionByName(added).distinct()


def gtfs_seconds(column):
    """'25:10:00' means 1:10 am the next day, so it cannot be read as a clock time."""
    parts = F.split(F.trim(F.col(column)), ":")
    return parts[0].cast("int") * 3600 + parts[1].cast("int") * 60 + parts[2].cast("int")


def service_time(seconds):
    """GTFS counts from noon minus 12 hours, which only differs when the clocks change."""
    local_noon = F.concat(F.col("service_date").cast("string"), F.lit(" 12:00:00"))
    noon = F.to_utc_timestamp(F.to_timestamp(local_noon), TIMEZONE)
    return F.timestamp_seconds(F.unix_timestamp(noon) - 12 * 3600 + seconds)


def expand_trips(spark, static_path, start, end):
    manifests = spark.read.schema(MANIFEST_SCHEMA).json(f"{static_path}/manifests")
    dates = version_per_date(service_dates(spark, start, end), manifests)
    versions = sorted({row.version for row in dates.collect()})
    if not versions:
        raise ValueError(f"no saved schedule covers {start} to {end}")

    def table(name):
        # Only the versions in use are read, one at a time since columns can change.
        parts = [
            spark.read.option("header", True)
            .csv(f"{static_path}/tables/{name}/version={version}")
            .withColumn("version", F.lit(version))
            for version in versions
        ]
        return reduce(lambda a, b: a.unionByName(b, allowMissingColumns=True), parts)

    services = active_services(dates, table("calendar"), table("calendar_dates"))
    buses = (
        table("routes")
        .where(F.col("route_type") == BUS)
        .select("version", "route_id", "route_short_name", "route_long_name")
    )
    trips = table("trips").select(
        "version", "route_id", "service_id", "trip_id", "trip_headsign", "direction_id"
    )
    times = (
        table("stop_times")
        .groupBy("version", "trip_id")
        .agg(
            F.min(gtfs_seconds("departure_time")).alias("start_seconds"),
            F.max(gtfs_seconds("arrival_time")).alias("end_seconds"),
            F.count("*").alias("stop_count"),
        )
    )
    return (
        services.join(trips, ["version", "service_id"])
        .join(buses, ["version", "route_id"])
        .join(times, ["version", "trip_id"])
        .select(
            "service_date",
            "trip_id",
            "route_id",
            "route_short_name",
            "route_long_name",
            "direction_id",
            "trip_headsign",
            service_time(F.col("start_seconds")).alias("start_ts"),
            service_time(F.col("end_seconds")).alias("end_ts"),
            F.floor(F.col("start_seconds") / 3600).cast("int").alias("start_hour"),
            "stop_count",
            F.col("version").alias("schedule_version"),
        )
    )
