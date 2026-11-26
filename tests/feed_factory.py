"""Builds GTFS-realtime protobuf feeds for tests, shaped like Metro Transit's."""

from datetime import date, datetime, timezone
from zoneinfo import ZoneInfo

from google.transit import gtfs_realtime_pb2 as rt

TZ = ZoneInfo("America/Chicago")


def positions_feed(feed_ts, vehicles):
    """vehicles: list of (vehicle_id, trip_id, route_id, lat, lon, ts)."""
    f = rt.FeedMessage()
    f.header.gtfs_realtime_version = "2.0"
    f.header.timestamp = feed_ts
    for vid, trip, route, lat, lon, ts in vehicles:
        e = f.entity.add()
        e.id = vid
        e.vehicle.vehicle.id = vid
        e.vehicle.trip.trip_id = trip
        e.vehicle.trip.route_id = route
        e.vehicle.position.latitude = lat
        e.vehicle.position.longitude = lon
        e.vehicle.position.bearing = 90
        e.vehicle.timestamp = ts
    return f


def trips_feed(feed_ts, trips, service_date: date, include_delay=True):
    """trips: list of (trip_id, route_id, [(stop_seq, stop_id, predicted_epoch, delay_secs), ...])."""
    f = rt.FeedMessage()
    f.header.gtfs_realtime_version = "2.0"
    f.header.timestamp = feed_ts
    for trip_id, route_id, stops in trips:
        e = f.entity.add()
        e.id = trip_id
        e.trip_update.trip.trip_id = trip_id
        e.trip_update.trip.route_id = route_id
        e.trip_update.trip.start_date = service_date.strftime("%Y%m%d")
        e.trip_update.timestamp = feed_ts
        for seq, stop_id, predicted, delay in stops:
            s = e.trip_update.stop_time_update.add()
            s.stop_sequence = seq
            s.stop_id = stop_id
            s.arrival.time = predicted
            if include_delay and delay is not None:
                s.arrival.delay = delay
    # a cancelled trip: must be ignored
    c = f.entity.add()
    c.id = "cancelled"
    c.trip_update.trip.trip_id = "CANCELLED-TRIP"
    c.trip_update.trip.schedule_relationship = rt.TripDescriptor.CANCELED
    return f


def epoch(dt):
    return int(dt.replace(tzinfo=timezone.utc).timestamp()) if dt.tzinfo is None else int(dt.timestamp())


def local_midnight_utc(d: date):
    return datetime(d.year, d.month, d.day, tzinfo=TZ).astimezone(timezone.utc)
