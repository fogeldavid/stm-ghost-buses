"""When a cancellation or outage counts. The trip runs 8:00 to 8:30 and is watched until 9:00."""

from datetime import UTC, date

import pytest

from ghostbuses import gold
from helpers import local

DAY = date(2026, 12, 1)


def at(time):
    return local(f"2026-12-01 {time}").astimezone(UTC).replace(tzinfo=None).isoformat(" ")


def rows(spark, values, columns):
    """Times travel as text, so the computer's own time zone cannot shift them."""
    frame = spark.createDataFrame(values, ", ".join(f"{name} string" for name in columns))
    return frame.withColumns(
        {name: frame[name].cast("timestamp") for name in columns if name.endswith("_ts")}
        | {"service_date": frame["service_date"].cast("date")}
    )


def label_one(spark, updates, down=(), seen=()):
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    day = str(DAY)
    schedule = rows(
        spark,
        [(day, "trip", at("08:00"), at("08:30"))],
        ["service_date", "trip_id", "start_ts", "end_ts"],
    )
    # The other trip keeps the tables from being empty.
    trip_updates = rows(
        spark,
        [(day, "other", at("08:10"), "SCHEDULED")]
        + [(day, "trip", at(time), status) for time, status in updates],
        ["service_date", "trip_id", "feed_ts", "trip_relationship"],
    )
    vehicles = rows(
        spark,
        [(day, "other", at("08:10"))] + [(day, "trip", at(time)) for time in seen],
        ["service_date", "trip_id", "seen_ts"],
    )
    outages = spark.createDataFrame(
        [("vehicle_positions", "2000-01-01 00:00:00", "2000-01-02 00:00:00")]
        + [(feed, at(start), at(end)) for feed, start, end in down],
        "feed string, s string, e string",
    ).selectExpr("feed", "CAST(s AS TIMESTAMP) outage_start", "CAST(e AS TIMESTAMP) outage_end")
    (trip,) = gold.label_trips(
        schedule, vehicles, trip_updates, outages, "2026-12-02 12:00:00"
    ).collect()
    return trip


@pytest.mark.parametrize(
    "updates, label, late",
    [
        (
            [("06:00", "SCHEDULED"), ("07:00", "CANCELED"), ("08:10", "CANCELED")],
            "cancelled",
            False,
        ),
        # Cancelled, then put back on the schedule before it was due.
        ([("06:00", "CANCELED"), ("06:05", "SCHEDULED"), ("08:10", "SCHEDULED")], "ghost", False),
        (
            [("06:00", "CANCELED"), ("06:05", "SCHEDULED"), ("07:50", "CANCELED")],
            "cancelled",
            False,
        ),
        # Riders saw it as cancelled when it was due, whatever happened next.
        ([("07:50", "CANCELED"), ("08:10", "SCHEDULED")], "cancelled", False),
        ([("07:50", "SCHEDULED"), ("08:10", "CANCELED")], "cancelled", True),
        ([("07:50", "SCHEDULED"), ("09:30", "CANCELED")], "ghost", False),
        # STM can drop a cancelled trip from the feed, so the last status still holds.
        ([("06:00", "DELETED")], "cancelled", False),
        ([("07:50", "SCHEDULED")], "ghost", False),
    ],
)
def test_when_a_cancellation_counts(spark, updates, label, late):
    trip = label_one(spark, updates)
    assert (trip.label, trip.cancelled_late) == (label, late)


@pytest.mark.parametrize(
    "feed, down, label",
    [
        ("vehicle_positions", ("08:05", "08:15"), "ghost"),  # 10 of 30 minutes hidden
        ("vehicle_positions", ("08:05", "08:20"), "unknown"),  # half
        ("vehicle_positions", ("07:00", "09:30"), "unknown"),
        # Only the extra watching time was hidden.
        ("vehicle_positions", ("08:30", "09:30"), "ghost"),
        # Buses could be seen, and the status came back before the watch ended.
        ("trip_updates", ("07:50", "08:55"), "ghost"),
        ("trip_updates", ("07:50", "09:05"), "unknown"),
    ],
)
def test_how_much_must_be_hidden(spark, feed, down, label):
    assert label_one(spark, [("07:00", "SCHEDULED")], [(feed, *down)]).label == label


def test_two_short_outages_add_up(spark):
    down = [("vehicle_positions", "08:00", "08:08"), ("vehicle_positions", "08:20", "08:28")]
    assert label_one(spark, [], down).label == "unknown"


def test_a_bus_seen_during_an_outage_still_ran(spark):
    down = [("vehicle_positions", "08:00", "08:25")]
    assert label_one(spark, [], down, seen=["08:27"]).label == "ran"
