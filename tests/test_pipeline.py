"""End-to-end: feed -> producer -> Kafka -> consumer -> Postgres -> views.

Uses librdkafka's built-in mock Kafka cluster (a real Kafka-protocol broker
running in-process), so it needs no Docker. Needs a Postgres from $PG* env vars.
"""

import io
import zipfile
from datetime import date, datetime, timedelta, timezone

import psycopg2
import pytest
from confluent_kafka import Producer

from transit import config, consumer, feeds, producer, static_gtfs
from tests.feed_factory import local_midnight_utc, positions_feed, trips_feed

SQL = open("sql/init.sql").read()


@pytest.fixture(scope="module")
def kafka():
    mock = Producer({"test.mock.num.brokers": 1})
    md = mock.list_topics(timeout=10)
    bootstrap = ",".join(f"{b.host}:{b.port}" for b in md.brokers.values())
    yield bootstrap, mock          # keep `mock` alive: it owns the cluster


@pytest.fixture()
def db():
    conn = psycopg2.connect(**config.pg_params())
    with conn.cursor() as cur:
        cur.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public;")
        cur.execute(SQL)
    conn.commit()
    yield conn
    conn.close()


def gtfs_zip(service_day_secs):
    z = io.BytesIO()
    with zipfile.ZipFile(z, "w") as f:
        f.writestr("routes.txt", "route_id,route_short_name,route_long_name,route_type\n901,Blue,METRO Blue Line,0\n6,6,Route 6,3\n")
        f.writestr("stops.txt", "stop_id,stop_name,stop_lat,stop_lon\nS1,Stop 1,44.97,-93.26\nS2,Stop 2,44.98,-93.27\nS3,Stop 3,44.99,-93.28\n")
        hms = lambda t: f"{t // 3600:02d}:{t % 3600 // 60:02d}:{t % 60:02d}"
        rows = "\n".join(f"T2,{seq},S{seq},{hms(t)},{hms(t)}" for seq, t in service_day_secs)
        f.writestr("stop_times.txt", f"trip_id,stop_sequence,stop_id,arrival_time,departure_time\n{rows}\n")
    return z.getvalue()


def drain(c, conn, max_rounds=40):
    total = 0
    for _ in range(max_rounds):
        n = consumer.process(c, conn, timeout=0.5)
        total += n
        if n == 0 and total:
            break
    return total


def test_end_to_end(kafka, db, monkeypatch):
    bootstrap, _ = kafka
    today = date.today()
    now = datetime.now(timezone.utc).replace(microsecond=0)
    past = now - timedelta(minutes=10)

    # static schedule: trip T2 scheduled at stop 1 = 'past' local time
    midnight = local_midnight_utc(today)
    sched_secs = int((past - midnight).total_seconds())
    static_gtfs.load(gtfs_zip([(1, sched_secs), (2, sched_secs + 600)]), db)

    pos = positions_feed(int(now.timestamp()), [
        ("1101", "T1", "901", 44.97, -93.26, int(now.timestamp())),
        ("1102", "T2", "6", 44.98, -93.27, int(now.timestamp())),
    ])
    trips = trips_feed(int(now.timestamp()), [
        # agency reports delay directly: 2 min late (on time)
        ("T1", "901", [(1, "S1", int(past.timestamp()), 120)]),
        # no delay field: must be computed from the schedule -> 8 min late
        ("T2", "6", [(1, "S1", int((past + timedelta(minutes=8)).timestamp()), None)]),
    ], today, include_delay=True)
    feeds_by_url = {config.VEHICLE_POSITIONS_URL: pos, config.TRIP_UPDATES_URL: trips}
    monkeypatch.setattr(feeds, "fetch_feed", lambda url: feeds_by_url[url])

    producer.ensure_topics(bootstrap)
    p = producer.make_producer(bootstrap)
    last = producer.poll_once(p, {})
    assert producer.poll_once(p, last) == last          # unchanged feed -> nothing re-published

    # a poison message must land in dead_letters, not crash the consumer
    p.produce(config.TOPIC_POSITIONS, key="bad", value=b"{not json")
    p.flush(10)

    c = consumer.make_consumer(bootstrap, group="test-1")
    assert drain(c, db) == 5          # 2 positions + 2 trips + 1 poison
    c.close()

    with db.cursor() as cur:
        cur.execute("SELECT count(*) FROM vehicle_positions")
        assert cur.fetchone()[0] == 2
        cur.execute("SELECT count(*) FROM dead_letters")
        assert cur.fetchone()[0] == 1
        cur.execute("SELECT trip_id, delay_secs FROM v_arrival_delays ORDER BY trip_id")
        delays = dict(cur.fetchall())
        assert delays["T1"] == 120
        assert abs(delays["T2"] - 480) <= 1
        cur.execute("SELECT route, on_time_pct FROM v_route_on_time ORDER BY route")
        assert dict(cur.fetchall()) == {"6": 0.0, "Blue": 100.0}
        cur.execute("SELECT count(*) FROM v_live_vehicles")
        assert cur.fetchone()[0] == 2


def test_redelivery_is_idempotent(kafka, db, monkeypatch):
    """A new consumer group re-reads every message from the start: row counts must not change."""
    bootstrap, _ = kafka
    for group in ("replay-a", "replay-b"):
        c = consumer.make_consumer(bootstrap, group=group)
        drain(c, db)
        c.close()
    with db.cursor() as cur:
        cur.execute("SELECT count(*) FROM vehicle_positions")
        assert cur.fetchone()[0] == 2
        cur.execute("SELECT count(*) FROM trip_stop_arrivals")
        assert cur.fetchone()[0] == 2


def test_older_prediction_never_overwrites_newer(db):
    rows_new = [("2026-11-25", "T9", 1, "S1", "6", "2026-11-25T12:00:00+00:00", 300, "2026-11-25T11:59:00+00:00")]
    rows_old = [("2026-11-25", "T9", 1, "S1", "6", "2026-11-25T12:30:00+00:00", 999, "2026-11-25T11:00:00+00:00")]
    consumer.write_batch(db, [], rows_new, [])
    consumer.write_batch(db, [], rows_old, [])          # arrives late, out of order
    with db.cursor() as cur:
        cur.execute("SELECT reported_delay_secs FROM trip_stop_arrivals WHERE trip_id = 'T9'")
        assert cur.fetchone()[0] == 300
