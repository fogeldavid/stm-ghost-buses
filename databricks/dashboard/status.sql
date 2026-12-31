-- One row for the tiles at the top. "Finished" means the last full day of collection.
WITH latest AS (
  SELECT
    max(fetched_ts) AS last_file,
    date_sub(to_date(from_utc_timestamp(max(fetched_ts), 'America/Montreal')), 1) AS finished_day
  FROM bronze_feed_snapshots
),
files AS (
  -- One file per minute. Days when the clocks change have 23 or 25 hours.
  SELECT min(readable) / ((
    unix_timestamp(to_utc_timestamp(date_add(max(finished_day), 1), 'America/Montreal'))
    - unix_timestamp(to_utc_timestamp(max(finished_day), 'America/Montreal'))
  ) / 60) AS files_share
  FROM (
    SELECT
      feed,
      finished_day,
      count_if(
        error IS NULL
        AND to_date(from_utc_timestamp(fetched_ts, 'America/Montreal')) = finished_day
      ) AS readable
    FROM bronze_feed_snapshots CROSS JOIN latest
    GROUP BY 1, 2
  )
),
rates AS (
  SELECT
    service_date,
    100 * count_if(label = 'ghost') / nullif(count_if(label != 'unknown'), 0) AS ghost_pct
  FROM gold_trip_status
  -- The first day of collection is only partly covered.
  WHERE service_date > (
    SELECT to_date(from_utc_timestamp(min(fetched_ts), 'America/Montreal'))
    FROM bronze_feed_snapshots
  )
  GROUP BY 1
),
trips AS (
  SELECT
    max(CASE WHEN service_date = finished_day THEN ghost_pct END) AS ghost_pct,
    avg(CASE WHEN service_date < finished_day THEN ghost_pct END) AS usual_pct
  FROM rates CROSS JOIN latest
  WHERE service_date BETWEEN date_sub(finished_day, 14) AND finished_day
),
outages AS (
  SELECT coalesce(max(minutes), 0) AS minutes_down
  FROM (
    SELECT
      feed,
      sum(unix_timestamp(least(
        outage_end, to_utc_timestamp(date_add(finished_day, 1), 'America/Montreal')
      )) - unix_timestamp(greatest(
        outage_start, to_utc_timestamp(finished_day, 'America/Montreal')
      ))) / 60 AS minutes
    FROM silver_feed_outages JOIN latest
      ON outage_start < to_utc_timestamp(date_add(finished_day, 1), 'America/Montreal')
      AND outage_end > to_utc_timestamp(finished_day, 'America/Montreal')
    GROUP BY feed
  )
),
matching AS (
  SELECT round(100 * max(match_rate), 2) AS match_pct
  FROM gold_match_rate
  WHERE feed_date = (SELECT finished_day FROM latest)
)
SELECT
  date_format(finished_day, 'EEE, MMM d') AS day_shown,
  date_format(from_utc_timestamp(last_file, 'America/Montreal'), 'MMM d, h:mm a') AS last_file,
  -- Each value is next to its limit, which decides if the tile is red or green.
  -- The first three limits match src/ghostbuses/checks.py.
  round(files_share, 4) AS files_share,
  0.95 AS files_limit,
  CAST(round(minutes_down) AS INT) AS minutes_down,
  72 AS downtime_limit,
  match_pct / 100 AS match_share,
  0.99 AS match_limit,
  round(ghost_pct / 100, 4) AS ghost_share,
  round(1.5 * usual_pct / 100, 4) AS ghost_limit
FROM latest CROSS JOIN files CROSS JOIN trips CROSS JOIN outages CROSS JOIN matching
