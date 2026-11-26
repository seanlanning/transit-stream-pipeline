from datetime import date

from transit import feeds, static_gtfs
from tests.feed_factory import positions_feed, trips_feed


def test_vehicle_positions_decode():
    f = positions_feed(1000, [("1101", "T1", "901", 44.97, -93.26, 990)])
    [v] = feeds.vehicle_positions(f)
    assert v["vehicle_id"] == "1101" and v["route_id"] == "901"
    assert v["position_ts"].startswith("1970-01-01T00:16:30")
    assert v["bearing"] == 90 and v["speed_mps"] is None


def test_trip_updates_skip_cancelled_and_parse_dates():
    f = trips_feed(2000, [("T1", "901", [(1, "S1", 1990, 60), (2, "S2", 2100, None)])], date(2026, 11, 25))
    out = feeds.trip_updates(f)
    assert [t["trip_id"] for t in out] == ["T1"]
    assert out[0]["service_date"] == "2026-11-25"
    assert out[0]["stops"][0]["delay_secs"] == 60
    assert out[0]["stops"][1]["delay_secs"] is None


def test_gtfs_times_past_midnight():
    assert static_gtfs.gtfs_time_to_secs("25:10:00") == 90600
    assert static_gtfs.gtfs_time_to_secs("") is None
