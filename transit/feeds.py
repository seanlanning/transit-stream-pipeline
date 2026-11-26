"""Fetch and decode GTFS-realtime feeds into plain dicts.

GTFS-realtime is the protobuf format transit agencies use to publish live
vehicle locations and arrival predictions. Decoding happens in the producer,
so everything on Kafka is plain JSON that any consumer can read.
"""

from datetime import datetime, timezone

import requests
from google.transit import gtfs_realtime_pb2


def fetch_feed(url, timeout=20):
    r = requests.get(url, timeout=timeout)
    r.raise_for_status()
    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(r.content)
    return feed


def _ts(epoch):
    return datetime.fromtimestamp(epoch, tz=timezone.utc).isoformat() if epoch else None


def _service_date(start_date):
    """GTFS start_date is 'YYYYMMDD'."""
    if start_date and len(start_date) == 8:
        return f"{start_date[:4]}-{start_date[4:6]}-{start_date[6:]}"
    return None


def vehicle_positions(feed):
    feed_ts = feed.header.timestamp
    out = []
    for ent in feed.entity:
        if not ent.HasField("vehicle"):
            continue
        v = ent.vehicle
        if not v.HasField("position"):
            continue
        out.append({
            "vehicle_id": v.vehicle.id or ent.id,
            "position_ts": _ts(v.timestamp or feed_ts),
            "trip_id": v.trip.trip_id or None,
            "route_id": v.trip.route_id or None,
            "latitude": round(v.position.latitude, 6),
            "longitude": round(v.position.longitude, 6),
            "bearing": v.position.bearing if v.position.HasField("bearing") else None,
            "speed_mps": v.position.speed if v.position.HasField("speed") else None,
        })
    return out


def trip_updates(feed):
    """One event per trip, carrying its list of stop-level predictions."""
    feed_ts = feed.header.timestamp
    out = []
    for ent in feed.entity:
        if not ent.HasField("trip_update"):
            continue
        tu = ent.trip_update
        if tu.trip.schedule_relationship == gtfs_realtime_pb2.TripDescriptor.CANCELED:
            continue
        stops = []
        for s in tu.stop_time_update:
            ev = s.arrival if s.HasField("arrival") else (s.departure if s.HasField("departure") else None)
            if ev is None:
                continue
            stops.append({
                "stop_sequence": s.stop_sequence,
                "stop_id": s.stop_id or None,
                "predicted_arrival": _ts(ev.time) if ev.HasField("time") else None,
                "delay_secs": ev.delay if ev.HasField("delay") else None,
            })
        if stops:
            out.append({
                "trip_id": tu.trip.trip_id,
                "route_id": tu.trip.route_id or None,
                "service_date": _service_date(tu.trip.start_date),
                "feed_ts": _ts(tu.timestamp or feed_ts),
                "stops": stops,
            })
    return out
