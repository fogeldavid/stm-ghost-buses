from datetime import UTC, date, datetime

import pytest

import static_schedule
from ghostbuses import schedule
from helpers import FolderS3, local, write_schedule_zip


@pytest.fixture(scope="module")
def static_path(tmp_path_factory):
    folder = tmp_path_factory.mktemp("static")
    zip_path = write_schedule_zip(folder / "gtfs.zip")
    now = datetime(2026, 12, 1, 9, tzinfo=UTC)
    static_schedule.save_if_changed(FolderS3(folder), "bucket", zip_path, now)
    return f"{folder}/static"


def trips_on(spark, static_path, day):
    rows = schedule.expand_trips(spark, static_path, day, day).collect()
    return {row.trip_id: row for row in rows}


def test_weekday_service_without_metro(spark, static_path):
    trips = trips_on(spark, static_path, date(2026, 12, 1))
    assert set(trips) == {"ran", "cancelled", "ghost", "outage", "late_night"}


def test_holiday_swaps_the_service(spark, static_path):
    assert set(trips_on(spark, static_path, date(2026, 12, 25))) == {"saturday"}


def test_times_past_midnight_fall_on_the_next_day(spark, static_path):
    trip = trips_on(spark, static_path, date(2026, 12, 1))["late_night"]
    start = trip.start_ts.astimezone(UTC)
    assert start == local("2026-12-02 01:10").astimezone(UTC)
    assert trip.start_hour == 25


@pytest.mark.parametrize("day", ["2027-03-14", "2026-11-01", "2026-12-01"])
def test_morning_times_are_right_when_clocks_change(spark, day):
    dates = schedule.service_dates(spark, day, day)
    row = dates.select(schedule.service_time(8 * 3600).alias("ts")).first()
    assert row.ts.astimezone(UTC) == local(f"{day} 08:00").astimezone(UTC)


def test_each_date_uses_the_schedule_known_at_the_time(spark):
    rows = [
        ("v1", date(2026, 12, 2), "20261026", "20270321", ""),
        ("v2", date(2026, 12, 4), "20261026", "20270321", ""),
        ("v3", date(2026, 12, 5), "20270105", "20270321", ""),
    ]
    manifests = spark.createDataFrame(rows, schedule.MANIFEST_SCHEMA)
    dates = schedule.service_dates(spark, "2026-12-01", "2026-12-06")
    chosen = schedule.version_per_date(dates, manifests).orderBy("service_date").collect()
    # Dec 1 is before the first download. v3 is newest on Dec 5 but starts in January.
    assert [row.version for row in chosen] == ["v1", "v1", "v1", "v2", "v2", "v2"]


def test_a_date_without_a_schedule_stops_the_run(spark, static_path):
    with pytest.raises(ValueError, match="no saved schedule"):
        schedule.expand_trips(spark, static_path, date(2028, 1, 1), date(2028, 1, 1))
