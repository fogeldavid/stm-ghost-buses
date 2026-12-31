"""Each test breaks one thing about a healthy day and expects the check to name it."""

from datetime import UTC, datetime, timedelta

import pytest

from ghostbuses import checks

VIEWS = ("bronze_feed_snapshots", "silver_feed_outages", "gold_match_rate", "gold_trip_status")
DAY_START = "to_utc_timestamp(DATE'{day}', 'America/Montreal')"


@pytest.fixture
def problems(spark):
    """Build the tables around the current time, because the check measures how old files are."""

    def run(hours_old=0, lost=0, unreadable=0, down=0, match_rate=0.998, trips=11_754):
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        newest = datetime.now(UTC) - timedelta(hours=hours_old)
        text = newest.strftime("%Y-%m-%d %H:%M:%S")
        day = spark.sql(
            f"SELECT date_sub(to_date(from_utc_timestamp('{text}', 'America/Montreal')), 1) d"
        ).first()["d"]
        start = DAY_START.format(day=day)
        spark.sql(f"""
            SELECT feed, {start} + make_interval(0, 0, 0, 0, 0, i) AS fetched_ts,
              CASE WHEN feed = 'trip_updates' AND i < {lost + unreadable} THEN 'broken' END AS error
            FROM (SELECT explode(sequence(0, 1439)) AS i)
            CROSS JOIN (SELECT explode(array('vehicle_positions', 'trip_updates')) AS feed)
            WHERE feed = 'vehicle_positions' OR i >= {lost}
            UNION ALL
            SELECT explode(array('vehicle_positions', 'trip_updates')), TIMESTAMP'{text}', NULL
        """).createOrReplaceTempView("bronze_feed_snapshots")
        spark.sql(f"""
            SELECT 'vehicle_positions' AS feed, {start} AS outage_start,
              {start} + make_interval(0, 0, 0, 0, 0, {down}) AS outage_end
            UNION ALL
            SELECT 'trip_updates', TIMESTAMP'2000-01-01', TIMESTAMP'2000-01-02'
        """).createOrReplaceTempView("silver_feed_outages")
        spark.createDataFrame(
            [(day, match_rate)], "feed_date date, match_rate double"
        ).createOrReplaceTempView("gold_match_rate")
        spark.range(trips).selectExpr(
            f"DATE'{day}' AS service_date", "'ran' AS label"
        ).createOrReplaceTempView("gold_trip_status")
        return checks.find_problems(spark)

    yield run
    for name in VIEWS:
        spark.catalog.dropTempView(name)


def test_a_normal_day_passes(problems):
    assert problems(lost=3, unreadable=2, down=16) == []


@pytest.mark.parametrize(
    "broken, expected",
    [
        ({"hours_old": 24}, "newest file is 24 hours old"),
        ({"lost": 100}, "trip_updates: 1340 readable files"),
        ({"unreadable": 100}, "trip_updates: 1340 readable files"),
        ({"down": 90}, "vehicle_positions: missing or frozen for 90 minutes"),
        ({"match_rate": 0.98}, "only 98.0% of live trips"),
        ({"trips": 8_000}, "only 8000 labelled trips"),
    ],
)
def test_each_problem_is_reported(problems, broken, expected):
    found = problems(**broken)
    assert found and all(expected in problem for problem in found)


def test_no_files_at_all(problems, spark):
    problems()
    spark.table("bronze_feed_snapshots").where("false").createOrReplaceTempView(
        "bronze_feed_snapshots"
    )
    assert checks.find_problems(spark) == ["no files at all"]
