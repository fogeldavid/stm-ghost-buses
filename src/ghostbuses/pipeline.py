"""Run the steps in order. Every step can be repeated safely for the same dates."""

from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

from pyspark.sql import functions as F

from ghostbuses import bronze, gold, schedule, silver

DEFAULT_DAYS = 3  # redo recent days, since late trips finish after midnight
ONE_DAY = timedelta(days=1)


def date_range(start=None, end=None, last_labelled=None):
    """Dates to process. Without a start date, go back far enough to cover missed days."""
    today = datetime.now(ZoneInfo(silver.TIMEZONE)).date()
    end = date.fromisoformat(end) if end else today
    if start:
        start = date.fromisoformat(start)
    else:
        start = end - (DEFAULT_DAYS - 1) * ONE_DAY
        if last_labelled:
            # The last labelled day was not over yet, and late trips from the day before
            # may not have been either.
            start = min(start, last_labelled - ONE_DAY)
    if start > end:
        raise ValueError(f"start date {start} is after end date {end}")
    return start, end


def last_labelled_date(spark):
    if not spark.catalog.tableExists("gold_trip_status"):
        return None
    return spark.table("gold_trip_status").agg(F.max("service_date")).first()[0]


def replace_dates(spark, frame, table, column, start, end):
    """Replace only these dates, in one transaction, so a rerun never duplicates rows."""
    writer = frame.write.format("delta")
    if spark.catalog.tableExists(table):
        # Delta on Spark 4 fails here if this is written with BETWEEN.
        condition = f"{column} >= '{start}' AND {column} <= '{end}'"
        writer = writer.mode("overwrite").option("replaceWhere", condition)
        # Lets a new column be added to a table that already exists.
        writer.option("mergeSchema", "true").saveAsTable(table)
    else:
        writer.partitionBy(column).saveAsTable(table)


def run_bronze(spark, raw_path, checkpoint_path, source="cloudFiles", predictions=True):
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    bronze.load_snapshots(spark, raw_path, checkpoint_path, source)
    for table in bronze.TABLES:
        if predictions or table != "bronze_stop_time_updates":
            bronze.load_table(spark, table, raw_path, checkpoint_path, source)


def run_silver(spark, static_path, start, end):
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    # Live rows for a service date can arrive a day early (cancellations) or on the next
    # days (trips after midnight).
    first, last = start - ONE_DAY, end + 2 * ONE_DAY
    vehicles, bad_vehicles = silver.clean_vehicles(
        spark.table("bronze_vehicle_positions"), first, last
    )
    updates, bad_updates = silver.clean_trip_updates(
        spark.table("bronze_trip_updates"), first, last
    )
    rejected = silver.quarantine(bad_vehicles, bad_updates)
    replace_dates(spark, vehicles, "silver_vehicle_positions", "feed_date", first, last)
    replace_dates(spark, updates, "silver_trip_updates", "feed_date", first, last)
    replace_dates(spark, rejected, "silver_quarantine", "feed_date", first, last)

    outages = silver.find_outages(spark.table("bronze_feed_snapshots"))
    outages.write.format("delta").mode("overwrite").saveAsTable("silver_feed_outages")

    # The day before is needed to match trips that run past midnight into the first day.
    trips = schedule.expand_trips(spark, static_path, first, end)
    replace_dates(spark, trips, "silver_scheduled_trips", "service_date", first, end)


def run_gold(spark, start, end, now=None):
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    now = now or datetime.now(UTC)
    first, last = start - ONE_DAY, end + 2 * ONE_DAY
    trips = spark.table("silver_scheduled_trips").where(F.col("service_date").between(first, end))
    vehicles = spark.table("silver_vehicle_positions").where(
        F.col("feed_date").between(first, last)
    )
    updates = spark.table("silver_trip_updates").where(F.col("feed_date").between(first, last))

    labels = gold.label_trips(
        trips.where(F.col("service_date") >= F.lit(start)),
        vehicles,
        updates,
        spark.table("silver_feed_outages"),
        now.strftime("%Y-%m-%d %H:%M:%S"),
    )
    replace_dates(spark, labels, "gold_trip_status", "service_date", start, end)

    rates = gold.match_rate(vehicles.where(F.col("feed_date").between(start, end)), trips)
    replace_dates(spark, rates, "gold_match_rate", "feed_date", start, end)
