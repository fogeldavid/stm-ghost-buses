"""Runs the dashboard's SQL on made-up days and checks that the built file is up to date."""

import importlib.util
import json
from datetime import UTC, date, timedelta
from pathlib import Path

import pytest

from ghostbuses import checks
from helpers import local

FOLDER = Path(__file__).parents[1] / "databricks" / "dashboard"
FEEDS = ("vehicle_positions", "trip_updates")
D1, D2, D3 = date(2026, 12, 1), date(2026, 12, 2), date(2026, 12, 3)
TABLES = ("bronze_feed_snapshots", "gold_trip_status", "gold_match_rate", "silver_feed_outages")


def utc(text):
    return local(text).astimezone(UTC).replace(tzinfo=None)


@pytest.fixture(scope="module")
def query(spark):
    """Temporary views stand in for the real tables. Collection runs from D1 6 pm to D3 5 am."""
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    start, end = utc("2026-12-01 18:00"), utc("2026-12-03 05:00")
    minutes = int((end - start).total_seconds() // 60)
    lost = {utc("2026-12-02 00:16"), utc("2026-12-02 00:17")}
    times = [start + timedelta(minutes=i) for i in range(minutes)]
    files = [
        (
            feed,
            str(time),
            "broken" if feed == FEEDS[0] and time == start + timedelta(days=1) else None,
        )
        for feed in FEEDS
        for time in times
        if time not in lost
    ]
    labels = [(D1, "unknown")] * 5 + [(D3, "ghost")] * 5
    labels += [(D2, "ran")] * 95 + [(D2, "cancelled")] * 2 + [(D2, "ghost")] * 3
    labels += [(D2, "unknown")] * 10
    outages = [
        # Runs past midnight: 10 of its 25 minutes belong to D2.
        (FEEDS[1], str(utc("2026-12-01 23:45")), str(utc("2026-12-02 00:10"))),
        (FEEDS[1], "2000-01-01 00:00:00", str(start)),
        (FEEDS[1], str(end), "2100-01-01 00:00:00"),
    ]
    rows = {
        "bronze_feed_snapshots": spark.createDataFrame(
            files, "feed string, t string, error string"
        ).selectExpr("feed", "CAST(t AS TIMESTAMP) AS fetched_ts", "error"),
        "gold_trip_status": spark.createDataFrame(labels, "service_date date, label string"),
        "gold_match_rate": spark.createDataFrame(
            [(D1, 0.99), (D2, 0.9975), (D3, 1.0)], "feed_date date, match_rate double"
        ),
        "silver_feed_outages": spark.createDataFrame(
            outages, "feed string, s string, e string"
        ).selectExpr(
            "feed", "CAST(s AS TIMESTAMP) AS outage_start", "CAST(e AS TIMESTAMP) AS outage_end"
        ),
    }
    for name in TABLES:
        rows[name].createOrReplaceTempView(name)

    def run(name):
        sql = (FOLDER / f"{name}.sql").read_text()
        return [row.asDict() for row in spark.sql(sql).collect()]

    yield run
    for name in TABLES:
        spark.catalog.dropTempView(name)


def test_daily_table_shows_only_finished_days(query):
    (day,) = query("daily_health")
    assert day["day"] == D2
    assert day["files_pct"] == 99.79  # the worse feed has 1,437 readable files out of 1,440
    assert (day["scheduled"], day["ghost"], day["unknown"]) == (110, 3, 10)
    assert day["ghost_pct"] == 3.0  # 3 of the 100 trips with a known outcome
    assert day["minutes_down"] == 10  # the outage before midnight belongs to D1


def test_tiles_describe_the_last_finished_day(query):
    (tiles,) = query("status")
    # Collection stopped on Dec 3 at 5 am, so Dec 2 is the last full day.
    assert (tiles["day_shown"], tiles["last_file"]) == ("Wed, Dec 2", "Dec 3, 4:59 AM")
    assert tiles["files_share"] == 0.9979
    assert tiles["minutes_down"] == 10
    assert tiles["match_share"] == 0.9975
    assert tiles["ghost_share"] == 0.03


def test_tiles_use_the_same_limits_as_the_data_check(query):
    (tiles,) = query("status")
    assert float(tiles["files_limit"]) == 1 - checks.MAX_LOST_SHARE
    assert tiles["downtime_limit"] == checks.MAX_LOST_SHARE * 1440
    assert float(tiles["match_limit"]) == checks.MIN_MATCH_RATE


@pytest.mark.parametrize("ghosts, level", [(4, "Usual"), (5, "High")])
def test_every_part_of_the_page_agrees_on_a_high_ghost_rate(query, spark, ghosts, level):
    """Earlier days average 3%, so the limit is 4.5%. The first, partial day is left out."""
    tables = {name: spark.table(name) for name in ("gold_trip_status", "bronze_feed_snapshots")}
    first = D1 - timedelta(days=3)
    days = [(first, 50), (first + timedelta(days=1), 3), (first + timedelta(days=2), 3)]
    rows = [
        (day, "ghost" if i < count else "ran")
        for day, count in [*days, (D1, 3), (D2, ghosts)]
        for i in range(100)
    ]
    spark.createDataFrame(rows, "service_date date, label string").createOrReplaceTempView(
        "gold_trip_status"
    )
    noons = ", ".join(f"TIMESTAMP'{day} 17:00:00'" for day, _ in days)
    tables["bronze_feed_snapshots"].unionByName(
        spark.sql(f"SELECT 'trip_updates' feed, explode(array({noons})) fetched_ts, '' error")
    ).createOrReplaceTempView("bronze_feed_snapshots")
    try:
        (tiles,) = query("status")
        assert tiles["ghost_limit"] == 0.045
        assert (tiles["ghost_share"] > tiles["ghost_limit"]) == (level == "High")
        assert query("ghost_rate")[-1]["level"] == level
        assert query("daily_health")[0]["ghost_level"] == level
    finally:
        for name, table in tables.items():
            table.createOrReplaceTempView(name)


def test_the_chart_keeps_only_the_last_30_days(query, spark):
    tables = {name: spark.table(name) for name in ("gold_trip_status", "bronze_feed_snapshots")}
    spark.sql(
        "SELECT explode(sequence(DATE'2026-10-01', DATE'2026-12-01')) AS service_date, 'ran' label"
    ).createOrReplaceTempView("gold_trip_status")
    spark.sql(
        "SELECT 'trip_updates' AS feed, explode(sequence(TIMESTAMP'2026-10-01 17:00:00', "
        "TIMESTAMP'2026-12-01 17:00:00', INTERVAL 1 DAY)) AS fetched_ts"
    ).createOrReplaceTempView("bronze_feed_snapshots")
    try:
        days = [row["day"] for row in query("ghost_rate")]
        assert (days[0], days[-1], len(days)) == (date(2026, 11, 1), date(2026, 11, 30), 30)
    finally:
        for name, table in tables.items():
            table.createOrReplaceTempView(name)


def test_dashboard_file_matches_the_sql():
    spec = importlib.util.spec_from_file_location("build", FOLDER / "build.py")
    build = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(build)
    assert build.OUTPUT.read_text() == build.build(), "Run databricks/dashboard/build.py"

    dashboard = json.loads(build.build())
    datasets = {item["name"] for item in dashboard["datasets"]}
    for item in dashboard["pages"][0]["layout"]:
        for query in item["widget"].get("queries", []):
            assert query["query"]["datasetName"] in datasets
