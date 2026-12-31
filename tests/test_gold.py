"""When a cancellation counts. The trip runs from 8:00 to 8:30 and is watched until 9:00."""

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
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    day = str(DAY)
    schedule = rows(
        spark,
        [(day, "trip", at("08:00"), at("08:30"))],
        ["service_date", "trip_id", "start_ts", "end_ts"],
    )
    trip_updates = rows(
        spark,
        [(day, "trip", at(time), status) for time, status in updates],
        ["service_date", "trip_id", "feed_ts", "trip_relationship"],
    )
    vehicles = rows(spark, [(day, "other", at("08:10"))], ["service_date", "trip_id", "seen_ts"])
    outages = rows(
        spark,
        [(day, "2000-01-01 00:00:00", "2000-01-02 00:00:00")],
        ["service_date", "outage_start_ts", "outage_end_ts"],
    ).selectExpr("outage_start_ts AS outage_start", "outage_end_ts AS outage_end")
    (trip,) = gold.label_trips(
        schedule, vehicles, trip_updates, outages, "2026-12-02 12:00:00"
    ).collect()
    assert (trip.label, trip.cancelled_late) == (label, late)
