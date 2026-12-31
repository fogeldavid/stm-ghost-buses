"""Gold: one label per scheduled trip, and the check that says if labels can be trusted."""

from pyspark.sql import functions as F

BEFORE_START = "INTERVAL 10 MINUTES"
AFTER_END = "INTERVAL 30 MINUTES"
MAX_HIDDEN = 0.5  # of the scheduled trip time. With less hidden, a bus would have been seen.

# Extra trips are not meant to be in the schedule, so they are not a matching failure.
EXTRA_TRIPS = ("ADDED", "UNSCHEDULED", "NEW", "REPLACEMENT", "DUPLICATED")


CANCELLED = ("CANCELED", "DELETED")


def cancelled_trips(trips, trip_updates):
    """Trips still marked as cancelled at their start, or cancelled while they should have run.

    STM sometimes cancels a trip and puts it back on the schedule later. Such a trip is
    expected to run again, so an earlier flag does not count.

    `cancelled_late` marks trips that were still on the schedule when they were due.
    """
    keys = ["service_date", "trip_id"]
    status = F.col("trip_relationship")
    updates = trip_updates.select(*keys, "feed_ts", "trip_relationship")
    ever = updates.where(status.isin(*CANCELLED)).select(keys).distinct()
    before_start = F.when(F.col("feed_ts") <= F.col("start_ts"), F.col("feed_ts"))
    during = (F.col("feed_ts") > F.col("start_ts")) & (F.col("feed_ts") <= F.col("window_end"))
    at_start = F.coalesce(F.col("status_at_start").isin(*CANCELLED), F.lit(False))
    return (
        updates.join(ever, keys, "left_semi")
        .join(trips.select(*keys, "start_ts", "window_end"), keys)
        .groupBy(keys)
        .agg(
            # max_by skips rows without a time, so this is the last status before the start.
            F.max_by(status, before_start).alias("status_at_start"),
            F.max(during & status.isin(*CANCELLED)).alias("cancelled_during"),
        )
        .where(at_start | F.col("cancelled_during"))
        .select(*keys, F.lit(True).alias("was_cancelled"), (~at_start).alias("cancelled_late"))
    )


def hidden_trips(trips, outages):
    """Trips where too much was hidden to tell a missing bus from a missing feed.

    Either bus positions were down for half of the scheduled time, or trip updates were
    down from the start until the end of the watch, so a cancellation could not be seen.
    The scheduled time is used because the extra watching time would hide the fact that a
    short trip was missed completely.
    """
    keys = ["service_date", "trip_id"]
    seconds = F.unix_timestamp
    overlap = seconds(F.least("outage_end", "end_ts")) - seconds(
        F.greatest("outage_start", "start_ts")
    )
    positions = F.col("feed") == "vehicle_positions"
    no_status = (
        (F.col("feed") == "trip_updates")
        & (F.col("outage_start") <= F.col("start_ts"))
        & (F.col("outage_end") >= F.col("window_end"))
    )
    overlaps = (F.col("outage_start") < F.col("window_end")) & (
        F.col("outage_end") > F.col("start_ts")
    )
    return (
        trips.select(*keys, "start_ts", "end_ts", "window_end")
        .join(F.broadcast(outages), overlaps)
        .groupBy(*keys, "start_ts", "end_ts")
        .agg(
            F.sum(F.when(positions, F.greatest(overlap, F.lit(0))).otherwise(0)).alias("hidden"),
            F.max(no_status).alias("no_status"),
        )
        .where(
            (F.col("hidden") >= MAX_HIDDEN * (seconds("end_ts") - seconds("start_ts")))
            | F.col("no_status")
        )
        .select(*keys, F.lit(True).alias("had_outage"))
    )


def label_trips(schedule, vehicles, trip_updates, outages, now):
    """Label trips whose full window is over. Later trips are left out until they finish.

    A sighting proves a trip ran and a flag shows it was cancelled, so both count even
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
    cancelled = cancelled_trips(trips, trip_updates)
    hidden = hidden_trips(trips, outages)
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
        .join(hidden, keys, "left")
        .withColumn("label", label)
        .fillna(0, ["sightings"])
        .fillna(False, ["was_cancelled", "cancelled_late", "had_outage"])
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
