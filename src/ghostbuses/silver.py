"""Silver: clean live rows, and a list of feed outages."""

from pyspark.sql import Window
from pyspark.sql import functions as F

TIMEZONE = "America/Montreal"
OUTAGE_MINUTES = 5
CLOCK_TOLERANCE = "INTERVAL 5 MINUTES"

# A generous box around the STM bus network.
LATITUDE = (45.2, 45.9)
LONGITUDE = (-74.3, -73.2)


def _split(rows, checks):
    """Return (good, rejected). Rejected rows list every check they failed."""
    # A check that gives null has not passed, so it counts as failed.
    failed = [F.when(~F.coalesce(ok, F.lit(False)), F.lit(name)) for name, ok in checks.items()]
    marked = rows.withColumn("reasons", F.concat_ws(", ", *failed))
    return marked.where("reasons = ''").drop("reasons"), marked.where("reasons != ''")


def _in_dates(rows, start, end):
    """Keep rows fetched between two Montreal dates, inclusive."""
    local_date = F.to_date(F.from_utc_timestamp("fetched_ts", TIMEZONE))
    return rows.withColumn("feed_date", local_date).where(F.col("feed_date").between(start, end))


def _not_future(column):
    limit = F.col("fetched_ts") + F.expr(CLOCK_TOLERANCE)
    return F.col(column).isNull() | (F.col(column) <= limit)


def clean_vehicles(bronze, start, end):
    rows = _in_dates(bronze, start, end).withColumn(
        "seen_ts", F.coalesce(F.timestamp_seconds("vehicle_epoch"), "feed_ts")
    )
    in_box = F.col("latitude").between(*LATITUDE) & F.col("longitude").between(*LONGITUDE)
    good, rejected = _split(
        rows,
        {
            "missing trip id": F.col("trip_id").isNotNull(),
            "missing time": F.col("seen_ts").isNotNull(),
            "outside Montreal": in_box,
            "time in the future": _not_future("seen_ts"),
        },
    )
    # The same feed can be fetched twice. Bus, trip and time identify one sighting.
    return good.dropDuplicates(["vehicle_id", "trip_id", "seen_ts"]), rejected


def clean_trip_updates(bronze, start, end):
    good, rejected = _split(
        _in_dates(bronze, start, end),
        {
            "missing trip id": F.col("trip_id").isNotNull(),
            "missing time": F.col("feed_ts").isNotNull(),
            "time in the future": _not_future("feed_ts"),
        },
    )
    fallback_date = F.to_date(F.from_utc_timestamp("feed_ts", TIMEZONE))
    good = good.withColumn(
        "service_date", F.coalesce(F.to_date("start_date", "yyyyMMdd"), fallback_date)
    )
    return good.dropDuplicates(["trip_id", "service_date", "feed_ts"]), rejected


def quarantine(vehicle_rejects, trip_rejects):
    """One table for all rejected rows, with the original row kept as JSON."""

    def pack(rows, feed):
        original = [column for column in rows.columns if column != "reasons"]
        return rows.select(
            "feed_date",
            F.lit(feed).alias("feed"),
            "reasons",
            "source_file",
            F.to_json(F.struct(*original)).alias("row_json"),
        )

    return pack(vehicle_rejects, "vehicle_positions").unionByName(
        pack(trip_rejects, "trip_updates")
    )


def find_outages(snapshots):
    """Gaps of more than 5 minutes in either feed, by STM's own feed time.

    Using the feed's time means a frozen feed (the same content sent again and again)
    counts as an outage too. So does the time before the first file and after the last.
    """
    times = snapshots.where("error IS NULL").select("feed", "feed_ts").distinct()
    by_feed = Window.partitionBy("feed").orderBy("feed_ts")
    gaps = (
        times.withColumn("next_ts", F.lead("feed_ts").over(by_feed))
        .where(F.expr(f"next_ts > feed_ts + INTERVAL {OUTAGE_MINUTES} MINUTES"))
        .select(
            "feed", F.col("feed_ts").alias("outage_start"), F.col("next_ts").alias("outage_end")
        )
    )
    edges = times.groupBy("feed").agg(
        F.min("feed_ts").alias("first_ts"), F.max("feed_ts").alias("last_ts")
    )
    before = edges.selectExpr(
        "feed", "TIMESTAMP '2000-01-01' AS outage_start", "first_ts AS outage_end"
    )
    after = edges.selectExpr(
        "feed", "last_ts AS outage_start", "TIMESTAMP '2100-01-01' AS outage_end"
    )
    return gaps.unionByName(before).unionByName(after)
