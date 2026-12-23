"""Gold: one label per scheduled trip, and the check that says if labels can be trusted."""

from pyspark.sql import functions as F

BEFORE_START = "INTERVAL 10 MINUTES"
AFTER_END = "INTERVAL 30 MINUTES"

# Extra trips are not meant to be in the schedule, so they are not a matching failure.
EXTRA_TRIPS = ("ADDED", "UNSCHEDULED", "NEW", "REPLACEMENT", "DUPLICATED")


def label_trips(schedule, vehicles, trip_updates, outages, now):
    """Label trips whose full window is over. Later trips are left out until they finish.

    A sighting proves a trip ran and a flag proves it was cancelled, so both count even
    during an outage. Only the absence of a bus needs a working feed.
    """
    trips = (
        schedule.withColumn("window_start", F.col("start_ts") - F.expr(BEFORE_START))
        .withColumn("window_end", F.col("end_ts") + F.expr(AFTER_END))
        .where(F.col("window_end") <= F.lit(now).cast("timestamp"))
    )
    keys = ["service_date", "trip_id"]
    windows = trips.select(*keys, "window_start", "window_end")

    # Matched by time instead of the feed's start date, which may be missing. The same
    # trip id on two days is a full day apart, so the windows never overlap.
    sightings = (
        windows.join(vehicles.select("trip_id", "seen_ts"), "trip_id")
        .where(F.col("seen_ts").between(F.col("window_start"), F.col("window_end")))
        .groupBy(keys)
        .agg(
            F.count("*").alias("sightings"),
            F.min("seen_ts").alias("first_seen_ts"),
            F.max("seen_ts").alias("last_seen_ts"),
        )
    )
    cancelled = (
        trip_updates.where(F.col("trip_relationship").isin("CANCELED", "DELETED"))
        .select(keys)
        .distinct()
        .withColumn("was_cancelled", F.lit(True))
    )
    overlaps = (F.col("outage_start") < F.col("window_end")) & (
        F.col("outage_end") > F.col("window_start")
    )
    affected = (
        windows.join(F.broadcast(outages), overlaps)
        .select(keys)
        .distinct()
        .withColumn("had_outage", F.lit(True))
    )
    label = (
        F.when(F.col("sightings") > 0, "ran")
        .when(F.col("was_cancelled"), "cancelled")
        .when(F.col("had_outage"), "unknown")
        .otherwise("ghost")
    )
    return (
        trips.drop("window_start", "window_end")
        .join(sightings, keys, "left")
        .join(cancelled, keys, "left")
        .join(affected, keys, "left")
        .withColumn("label", label)
        .fillna(0, ["sightings"])
        .fillna(False, ["was_cancelled", "had_outage"])
    )


def match_rate(vehicles, schedule):
    """Share of live trips found in the schedule, per day.

    A trip after midnight belongs to the previous service date, so both days are checked.
    """
    live = (
        vehicles.where(~F.col("trip_relationship").isin(*EXTRA_TRIPS))
        .select("feed_date", "trip_id")
        .distinct()
    )
    same_day = schedule.select(F.col("service_date").alias("feed_date"), "trip_id")
    next_day = schedule.select(F.date_add("service_date", 1).alias("feed_date"), "trip_id")
    known = same_day.union(next_day).distinct().withColumn("matched", F.lit(1))
    return (
        live.join(known, ["feed_date", "trip_id"], "left")
        .groupBy("feed_date")
        .agg(F.count("*").alias("live_trips"), F.count("matched").alias("matched_trips"))
        .withColumn("match_rate", F.col("matched_trips") / F.col("live_trips"))
    )
