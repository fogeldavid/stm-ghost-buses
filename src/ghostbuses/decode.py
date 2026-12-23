"""Turn one saved live-feed file into plain rows. No Spark here, so it is easy to test.

Spark sends this module to its workers, so it must not keep protobuf objects in
module-level variables: they cannot be sent.
"""

import gzip

from google.transit import gtfs_realtime_pb2


def _status_name(enum, number):
    try:
        return enum.Name(number)
    except ValueError:  # a status newer than this library
        return str(number)


def _parse(content):
    message = gtfs_realtime_pb2.FeedMessage()
    message.ParseFromString(gzip.decompress(content))
    return message


def _entities(content):
    """An unreadable file gives no rows here. decode_snapshot records its error."""
    try:
        return _parse(content).entity
    except Exception:
        return []


def _trip(trip):
    return {
        "trip_id": trip.trip_id or None,
        "start_date": trip.start_date or None,
        "route_id": trip.route_id or None,
        "trip_relationship": _status_name(
            gtfs_realtime_pb2.TripDescriptor.ScheduleRelationship, trip.schedule_relationship
        ),
    }


def decode_snapshot(content):
    """One summary per file, including files that cannot be read."""
    try:
        message = _parse(content)
        if not message.header.timestamp:
            raise ValueError("feed has no timestamp")
        return {
            "feed_epoch": message.header.timestamp,
            "entity_count": len(message.entity),
            "error": None,
        }
    except Exception as error:
        text = f"{type(error).__name__}: {error}"[:300]
        return {"feed_epoch": None, "entity_count": None, "error": text}


def decode_vehicles(content):
    rows = []
    for entity in _entities(content):
        if entity.HasField("vehicle"):
            vehicle = entity.vehicle
            has_position = vehicle.HasField("position")
            rows.append(
                {
                    **_trip(vehicle.trip),
                    "vehicle_id": vehicle.vehicle.id or entity.id or None,
                    "latitude": float(vehicle.position.latitude) if has_position else None,
                    "longitude": float(vehicle.position.longitude) if has_position else None,
                    "stop_sequence": vehicle.current_stop_sequence,
                    "vehicle_epoch": vehicle.timestamp or None,
                }
            )
    return rows


def decode_trip_updates(content):
    return [
        {**_trip(entity.trip_update.trip), "stop_count": len(entity.trip_update.stop_time_update)}
        for entity in _entities(content)
        if entity.HasField("trip_update")
    ]


def decode_stop_times(content):
    """Arrival predictions. Not used in v1, but saved so they can be scored in v2."""
    return [
        {
            "trip_id": entity.trip_update.trip.trip_id or None,
            "start_date": entity.trip_update.trip.start_date or None,
            "stop_id": stop.stop_id or None,
            "stop_sequence": stop.stop_sequence,
            "arrival_epoch": stop.arrival.time or None,
            "departure_epoch": stop.departure.time or None,
            "stop_relationship": _status_name(
                gtfs_realtime_pb2.TripUpdate.StopTimeUpdate.ScheduleRelationship,
                stop.schedule_relationship,
            ),
        }
        for entity in _entities(content)
        if entity.HasField("trip_update")
        for stop in entity.trip_update.stop_time_update
    ]
