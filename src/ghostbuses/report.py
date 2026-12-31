"""Summaries for the first report."""

from pyspark.sql import functions as F

# Below this, unmatched trip ids could be creating fake ghosts, so the day is left out.
MIN_MATCH_RATE = 0.99


def summarize(trips, *columns):
    """Trip counts and ghost rate. Unknown trips are counted but left out of the rate."""
    counts = [
        F.count(F.when(F.col("label") == label, 1)).alias(label)
        for label in ("ran", "cancelled", "ghost", "unknown")
    ]
    # Part of the cancelled trips, not added to them: riders were told after the start time.
    late = (F.col("label") == "cancelled") & F.col("cancelled_late")
    counts.append(F.count(F.when(late, 1)).alias("cancelled_late"))
    known = F.col("ran") + F.col("cancelled") + F.col("ghost")
    return (
        trips.groupBy(*columns)
        .agg(*counts)
        .withColumn("known_trips", known)
        .withColumn(
            "ghost_pct",
            F.when(
                F.col("known_trips") > 0, F.round(100 * F.col("ghost") / F.col("known_trips"), 2)
            ),
        )
    )


def build_report(trips, match_rates, min_trips=200):
    trusted = match_rates.where(F.col("match_rate") >= MIN_MATCH_RATE)
    trips = trips.join(
        trusted.select(F.col("feed_date").alias("service_date")), "service_date"
    ).withColumn(
        "day_type", F.when(F.dayofweek("service_date").isin(1, 7), "weekend").otherwise("weekday")
    )
    routes = summarize(trips, "route_short_name", "route_long_name")
    return {
        "overall": summarize(trips),
        # Routes with few trips give jumpy percentages, so they are not ranked.
        "worst_routes": routes.where(F.col("known_trips") >= min_trips)
        .orderBy(F.desc("ghost_pct"))
        .limit(15),
        "by_hour": summarize(trips, "day_type", "start_hour").orderBy("day_type", "start_hour"),
        "by_date": summarize(trips, "service_date").orderBy("service_date"),
    }
