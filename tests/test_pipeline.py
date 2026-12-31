"""Runs every step on two handmade days of files, in the same layout as S3."""

import json
from datetime import UTC, date, timedelta

import pytest

import collector
import static_schedule
from ghostbuses import decode, pipeline, report
from helpers import CANCELED, FolderS3, feed, local, write_schedule_zip

DAY = date(2026, 12, 1)
START, END = local("2026-12-01 07:00"), local("2026-12-02 03:00")
OUTAGE = local("2026-12-01 12:00"), local("2026-12-01 12:20")
LABELS = {
    "ran": "ran",
    "cancelled": "cancelled",
    "ghost": "ghost",
    "outage": "unknown",
    "late_night": "ran",
}


def save(folder, name, fetched, body):
    path = folder / collector.object_key(name, fetched.astimezone(UTC))
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(body)


def write_files(folder):
    now = START
    while now <= END:
        if not OUTAGE[0] < now < OUTAGE[1]:
            buses = []
            if local("2026-12-01 08:05") <= now <= local("2026-12-01 08:30"):
                buses.append({"trip_id": "ran", "start_date": "20261201"})
                buses.append({"bus": "far", "trip_id": "ghost", "lat": 0.0, "lon": 0.0})
                buses.append({"bus": "parked"})
                future = now + timedelta(hours=1)
                buses.append({"bus": "early", "trip_id": "ghost", "seen": future})
            if local("2026-12-01 10:00") <= now <= local("2026-12-01 10:05"):
                # The right trip id but long after its window, so it is still a ghost.
                buses.append({"trip_id": "ghost", "start_date": "20261201"})
            if now >= local("2026-12-02 01:10"):
                buses.append({"trip_id": "late_night"})  # no start date from STM
            cancelled = {"trip_id": "cancelled", "start_date": "20261201", "status": CANCELED}
            running = {"trip_id": "ran", "start_date": "20261201", "stops": 2}
            save(folder, "vehicle_positions", now, feed(now, vehicles=buses))
            save(folder, "trip_updates", now, feed(now, trips=[cancelled, running]))
        now += timedelta(minutes=2)
    # The same feed fetched twice, and a file that cannot be read.
    first = local("2026-12-01 08:06")
    repeat = {"trip_id": "ran", "start_date": "20261201"}
    save(folder, "vehicle_positions", first + timedelta(seconds=30), feed(first, [repeat]))
    save(folder, "vehicle_positions", first + timedelta(seconds=40), b"broken")


def run(spark, folder):
    pipeline.run_bronze(spark, f"{folder}/raw", f"{folder}/checkpoints", source="binaryFile")
    pipeline.run_silver(spark, f"{folder}/static", DAY, DAY)
    pipeline.run_gold(spark, DAY, DAY, now=local("2026-12-02 12:00").astimezone(UTC))


@pytest.fixture(scope="module")
def folder(spark, tmp_path_factory):
    folder = tmp_path_factory.mktemp("bucket")
    zip_path = write_schedule_zip(folder / "gtfs.zip")
    static_schedule.save_if_changed(FolderS3(folder), "bucket", zip_path, START)
    write_files(folder)
    run(spark, folder)
    return folder


def labels(spark):
    return {row.trip_id: row.label for row in spark.table("gold_trip_status").collect()}


def test_every_trip_gets_the_expected_label(spark, folder):
    assert labels(spark) == LABELS


def test_bronze_matches_the_files(spark, folder):
    files = list((folder / "raw").rglob("*.pb.gz"))
    snapshots = spark.table("bronze_feed_snapshots")
    assert snapshots.count() == len(files)
    assert snapshots.where("error IS NOT NULL").count() == 1

    positions = [file.read_bytes() for file in files if "vehicle_positions" in str(file)]
    updates = [file.read_bytes() for file in files if "trip_updates" in str(file)]
    for table, contents, decoder in (
        ("bronze_vehicle_positions", positions, decode.decode_vehicles),
        ("bronze_trip_updates", updates, decode.decode_trip_updates),
        ("bronze_stop_time_updates", updates, decode.decode_stop_times),
    ):
        expected = sum(len(decoder(content)) for content in contents)
        assert expected > 0
        assert spark.table(table).count() == expected


def test_bad_rows_are_quarantined_with_a_reason(spark, folder):
    rows = spark.table("silver_quarantine").collect()
    assert {row.reasons for row in rows} == {
        "outside Montreal",
        "missing trip id",
        "time in the future",
    }
    assert "far" in {json.loads(row.row_json)["vehicle_id"] for row in rows}


def test_repeated_snapshots_are_counted_once(spark, folder):
    seen = spark.table("silver_vehicle_positions").where("trip_id = 'ran'")
    assert seen.count() == seen.select("seen_ts").distinct().count()


def test_the_outage_is_found_in_both_feeds(spark, folder):
    inside = spark.table("silver_feed_outages").where(
        "outage_start > '2020-01-01' AND outage_end < '2090-01-01'"
    )
    found = {
        (
            row.feed,
            row.outage_start.astimezone(UTC),
            row.outage_end.astimezone(UTC),
        )
        for row in inside.collect()
    }
    assert found == {(name, *OUTAGE) for name in ("vehicle_positions", "trip_updates")}


def test_match_rate_and_report(spark, folder):
    rates = spark.table("gold_match_rate")
    assert [row.match_rate for row in rates.collect()] == [1.0]

    summary = report.build_report(spark.table("gold_trip_status"), rates, min_trips=1)
    overall = summary["overall"].first()
    assert (overall.ran, overall.cancelled, overall.ghost, overall.unknown) == (2, 1, 1, 1)
    assert overall.cancelled_late == 0
    assert overall.ghost_pct == 25.0  # 1 of 4, since the unknown trip is left out
    assert summary["worst_routes"].first().route_short_name == "24"
    assert summary["by_hour"].count() == 3

    unmatched = rates.selectExpr("feed_date", "0.5 AS match_rate")
    assert report.build_report(spark.table("gold_trip_status"), unmatched)["by_date"].count() == 0


def test_running_again_changes_nothing(spark, folder):
    tables = [row.tableName for row in spark.sql("SHOW TABLES").collect()]
    before = {name: spark.table(name).count() for name in tables}
    run(spark, folder)
    assert {name: spark.table(name).count() for name in tables} == before
    assert labels(spark) == LABELS


def test_unfinished_trips_are_not_labelled(spark, folder):
    noon = local("2026-12-01 12:45").astimezone(UTC)
    pipeline.run_gold(spark, DAY, DAY, now=noon)
    assert set(labels(spark)) == {"ran", "cancelled", "ghost"}


def test_missed_days_are_caught_up(spark, folder):
    assert pipeline.last_labelled_date(spark) == DAY
    # A normal day covers three days, the same as before.
    assert pipeline.date_range(end="2026-12-02", last_labelled=DAY)[0] == date(2026, 11, 30)
    # After a break it goes back to the day before the last labelled one.
    assert pipeline.date_range(end="2026-12-09", last_labelled=DAY)[0] == date(2026, 11, 30)
    assert pipeline.date_range("2026-12-08", "2026-12-09", DAY)[0] == date(2026, 12, 8)
    assert pipeline.date_range(end="2026-12-09")[0] == date(2026, 12, 7)


def test_a_new_column_can_be_added_to_an_existing_table(spark, folder):
    trips = spark.range(1).selectExpr(f"DATE'{DAY}' AS day", "'a' AS trip_id")
    pipeline.replace_dates(spark, trips, "grows", "day", DAY, DAY)
    pipeline.replace_dates(spark, trips.selectExpr("*", "true AS late"), "grows", "day", DAY, DAY)
    assert [row.asDict() for row in spark.table("grows").collect()] == [
        {"day": DAY, "trip_id": "a", "late": True}
    ]
    spark.sql("DROP TABLE grows")
