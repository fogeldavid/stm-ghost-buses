-- Ghost rate for the last 30 finished days. "High" is more than 1.5 times the average of up to 14 days before.
WITH days AS (
  SELECT DISTINCT to_date(from_utc_timestamp(fetched_ts, 'America/Montreal')) AS day
  FROM bronze_feed_snapshots
),
rates AS (
  SELECT
    service_date AS day,
    100 * count_if(label = 'ghost') / nullif(count_if(label != 'unknown'), 0) AS pct
  FROM gold_trip_status
  WHERE service_date > (SELECT min(day) FROM days) AND service_date < (SELECT max(day) FROM days)
  GROUP BY 1
),
compared AS (
  SELECT day, pct, avg(pct) OVER (ORDER BY day ROWS BETWEEN 14 PRECEDING AND 1 PRECEDING) AS usual
  FROM rates
)
SELECT
  day,
  CASE WHEN pct > 1.5 * usual THEN 'High' ELSE 'Usual' END AS level,
  round(pct / 100, 4) AS ghost_share
FROM compared
WHERE day > (SELECT date_sub(max(day), 30) FROM compared)
ORDER BY day
