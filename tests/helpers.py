"""Handmade feeds, a tiny schedule, and a stand-in for S3 that writes to a folder."""

import gzip
import io
import shutil
import zipfile
from datetime import datetime
from zoneinfo import ZoneInfo

from google.transit import gtfs_realtime_pb2

MONTREAL = ZoneInfo("America/Montreal")
CANCELED = gtfs_realtime_pb2.TripDescriptor.CANCELED


def local(text):
    """'2026-12-01 08:00' in Montreal, as an aware datetime."""
    return datetime.fromisoformat(text).replace(tzinfo=MONTREAL)


def feed(feed_time, vehicles=(), trips=()):
    message = gtfs_realtime_pb2.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    message.header.timestamp = int(feed_time.timestamp())
    for number, row in enumerate(vehicles):
        vehicle = message.entity.add(id=f"v{number}").vehicle
        vehicle.vehicle.id = row.get("bus", f"bus{number}")
        vehicle.trip.trip_id = row.get("trip_id", "")
        vehicle.trip.start_date = row.get("start_date", "")
        vehicle.position.latitude = row.get("lat", 45.5)
        vehicle.position.longitude = row.get("lon", -73.6)
        vehicle.timestamp = int(row.get("seen", feed_time).timestamp())
    for number, row in enumerate(trips):
        update = message.entity.add(id=f"t{number}").trip_update
        update.trip.trip_id = row["trip_id"]
        update.trip.start_date = row.get("start_date", "")
        update.trip.schedule_relationship = row.get("status", 0)
        for sequence in range(row.get("stops", 0)):
            stop = update.stop_time_update.add(stop_sequence=sequence, stop_id=str(sequence))
            stop.arrival.time = message.header.timestamp + 60 * sequence
    return gzip.compress(message.SerializeToString())


SCHEDULE = {
    "feed_info": "feed_start_date,feed_end_date\n20261026,20270321\n",
    "routes": "route_id,route_type,route_short_name,route_long_name\n"
    "1,1,1,Verte\n24,3,24,Sherbrooke\n",
    "calendar": "service_id,monday,tuesday,wednesday,thursday,friday,saturday,sunday,"
    "start_date,end_date\n"
    "WEEK,1,1,1,1,1,0,0,20261026,20270321\n"
    "SAT,0,0,0,0,0,1,0,20261026,20270321\n",
    # Friday 25 December runs the Saturday service instead of the weekday one.
    "calendar_dates": "service_id,date,exception_type\nWEEK,20261225,2\nSAT,20261225,1\n",
    "trips": "route_id,service_id,trip_id,trip_headsign,direction_id\n"
    + "".join(
        f"{route},{service},{trip},Est,0\n"
        for route, service, trip in [
            ("24", "WEEK", "ran"),
            ("24", "WEEK", "cancelled"),
            ("24", "WEEK", "ghost"),
            ("24", "WEEK", "outage"),
            ("24", "WEEK", "late_night"),
            ("24", "SAT", "saturday"),
            ("1", "WEEK", "metro"),
        ]
    ),
    "stop_times": "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
    + "".join(
        f"{trip},{first},{first},a,1\n{trip},{last},{last},b,2\n"
        for trip, first, last in [
            ("ran", "08:00:00", "08:30:00"),
            ("cancelled", "08:00:00", "08:30:00"),
            ("ghost", "08:00:00", "08:30:00"),
            ("outage", "12:00:00", "12:30:00"),
            ("late_night", "25:10:00", "25:40:00"),
            ("saturday", "08:00:00", "08:30:00"),
            ("metro", "08:00:00", "08:30:00"),
        ]
    ),
}


def write_schedule_zip(path, **changes):
    with zipfile.ZipFile(path, "w") as archive:
        for name, text in {**SCHEDULE, **changes}.items():
            archive.writestr(f"{name}.txt", text)
    return path


class FolderS3:
    """The few S3 calls the Lambdas use, on a local folder."""

    def __init__(self, root):
        self.root = root

    def _path(self, key):
        path = self.root / key
        path.parent.mkdir(parents=True, exist_ok=True)
        return path

    def put_object(self, Bucket, Key, Body):
        self._path(Key).write_bytes(Body)

    def upload_file(self, filename, bucket, key):
        shutil.copy(filename, self._path(key))

    def get_object(self, Bucket, Key):
        return {"Body": io.BytesIO((self.root / Key).read_bytes())}

    def get_paginator(self, name):
        return self

    def paginate(self, Bucket, Prefix):
        files = sorted(p for p in (self.root / Prefix).rglob("*") if p.is_file())
        return [{"Contents": [{"Key": str(file.relative_to(self.root))} for file in files]}]
