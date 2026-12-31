"""Checks on the last finished day. A run can succeed and still be working with bad data."""

from ghostbuses.report import MIN_MATCH_RATE

MAX_AGE_HOURS = 23  # new files arrive every 24 hours, so a missed copy goes over this
MAX_LOST_SHARE = 0.05  # of a day's files, or of its minutes
MIN_TRIPS = 10_000  # Sundays have about 11,750, so fewer means part of the schedule is missing

FACTS = """
WITH feeds AS (SELECT explode(array('vehicle_positions', 'trip_updates')) AS feed),
latest AS (
  SELECT date_sub(to_date(from_utc_timestamp(max(fetched_ts), 'America/Montreal')), 1) AS day
  FROM bronze_feed_snapshots
),
bounds AS (
  SELECT
    day,
    to_utc_timestamp(day, 'America/Montreal') AS day_start,
    to_utc_timestamp(date_add(day, 1), 'America/Montreal') AS day_end
  FROM latest
),
files AS (
  SELECT
    feed,
    (unix_timestamp() - unix_timestamp(max(fetched_ts))) / 3600 AS age_hours,
    count_if(fetched_ts >= day_start AND fetched_ts < day_end AND error IS NULL) AS readable
  FROM bronze_feed_snapshots CROSS JOIN bounds
  GROUP BY feed
),
downtime AS (
  SELECT
    feed,
    sum(unix_timestamp(least(outage_end, day_end))
      - unix_timestamp(greatest(outage_start, day_start))) / 60 AS minutes_down
  FROM silver_feed_outages JOIN bounds ON outage_start < day_end AND outage_end > day_start
  GROUP BY feed
)
SELECT
  feeds.feed,
  CAST(day AS STRING) AS day,
  CAST(age_hours AS DOUBLE) AS age_hours,
  coalesce(readable, 0) AS readable,
  -- 1,440 minutes, or 1,380 or 1,500 when the clocks change.
  CAST((unix_timestamp(day_end) - unix_timestamp(day_start)) / 60 AS DOUBLE) AS minutes_in_day,
  CAST(coalesce(minutes_down, 0) AS DOUBLE) AS minutes_down
FROM feeds
CROSS JOIN bounds
LEFT JOIN files ON files.feed = feeds.feed
LEFT JOIN downtime ON downtime.feed = feeds.feed
ORDER BY feeds.feed
"""


def find_problems(spark):
    """Describe everything wrong with the newest data. An empty list means it can be trusted."""
    problems = []
    facts = spark.sql(FACTS).collect()
    day = facts[0].day
    if day is None:
        return ["no files at all"]
    for row in facts:
        if row.age_hours is None:
            problems.append(f"{row.feed}: no files at all")
            continue
        if row.age_hours > MAX_AGE_HOURS:
            problems.append(f"{row.feed}: newest file is {row.age_hours:.0f} hours old")
        if row.readable < (1 - MAX_LOST_SHARE) * row.minutes_in_day:
            problems.append(
                f"{row.feed}: {row.readable} readable files on {row.day}, "
                f"expected about {row.minutes_in_day:.0f}"
            )
        if row.minutes_down > MAX_LOST_SHARE * row.minutes_in_day:
            problems.append(
                f"{row.feed}: missing or frozen for {row.minutes_down:.0f} minutes on {row.day}"
            )

    rate = spark.sql(
        f"SELECT max(match_rate) AS rate FROM gold_match_rate WHERE feed_date = DATE'{day}'"
    ).first()["rate"]
    if rate is None:
        problems.append(f"no match rate for {day}")
    elif rate < MIN_MATCH_RATE:
        problems.append(
            f"only {rate:.1%} of live trips on {day} are in the schedule, "
            f"the limit is {MIN_MATCH_RATE:.0%}"
        )
    trips = spark.sql(
        f"SELECT count(*) AS n FROM gold_trip_status WHERE service_date = DATE'{day}'"
    ).first()["n"]
    if trips < MIN_TRIPS:
        problems.append(f"only {trips} labelled trips for {day}, expected at least {MIN_TRIPS}")
    return problems
