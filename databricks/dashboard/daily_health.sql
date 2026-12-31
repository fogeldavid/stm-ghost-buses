-- One row per finished day: what was collected, how well it matched, how trips were labelled.
WITH files AS (
  SELECT
    to_date(from_utc_timestamp(fetched_ts, 'America/Montreal')) AS day,
    -- The worse of the two feeds, so that a good one can't hide a bad one.
    least(
      count_if(feed = 'vehicle_positions' AND error IS NULL),
      count_if(feed = 'trip_updates' AND error IS NULL)
    ) AS readable
  FROM bronze_feed_snapshots
  GROUP BY 1
),
labels AS (
  SELECT
    service_date AS day,
    count(*) AS scheduled,
    count_if(label = 'ran') AS ran,
    count_if(label = 'cancelled') AS cancelled,
    count_if(label = 'ghost') AS ghost,
    count_if(label = 'unknown') AS unknown,
    100 * count_if(label = 'ghost') / nullif(count_if(label != 'unknown'), 0) AS ghost_pct
  FROM gold_trip_status
  GROUP BY 1
),
downtime AS (
  SELECT day, max(minutes) AS minutes_down
  FROM (
    SELECT
      day,
      feed,
      sum(unix_timestamp(least(
        outage_end, to_utc_timestamp(date_add(day, 1), 'America/Montreal')
      )) - unix_timestamp(greatest(
        outage_start, to_utc_timestamp(day, 'America/Montreal')
      ))) / 60 AS minutes
    FROM files JOIN silver_feed_outages
      ON outage_start < to_utc_timestamp(date_add(day, 1), 'America/Montreal')
      AND outage_end > to_utc_timestamp(day, 'America/Montreal')
    GROUP BY 1, 2
  )
  GROUP BY 1
)
SELECT
  files.day,
  -- One file per minute. Days when the clocks change have 23 or 25 hours.
  round(100 * readable / ((
    unix_timestamp(to_utc_timestamp(date_add(files.day, 1), 'America/Montreal'))
    - unix_timestamp(to_utc_timestamp(files.day, 'America/Montreal'))
  ) / 60), 2) AS files_pct,
  CAST(round(coalesce(minutes_down, 0)) AS INT) AS minutes_down,
  round(100 * match_rate, 2) AS match_pct,
  scheduled,
  ran,
  cancelled,
  ghost,
  unknown,
  round(ghost_pct, 2) AS ghost_pct,
  -- The same rule as the chart: over 1.5 times the average of up to 14 days before.
  CASE
    WHEN ghost_pct > 1.5 * avg(ghost_pct) OVER (
      ORDER BY files.day ROWS BETWEEN 14 PRECEDING AND 1 PRECEDING
    ) THEN 'High'
    ELSE 'Usual'
  END AS ghost_level
FROM files
LEFT JOIN labels ON labels.day = files.day
LEFT JOIN downtime ON downtime.day = files.day
LEFT JOIN gold_match_rate ON feed_date = files.day
-- The first and last day are only partly collected.
WHERE files.day > (SELECT min(day) FROM files) AND files.day < (SELECT max(day) FROM files)
ORDER BY files.day DESC
