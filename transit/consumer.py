"""Reads both topics from Kafka and writes them to Postgres in micro-batches.

Delivery guarantee: offsets are committed to Kafka only AFTER the batch is
committed to Postgres (at-least-once). Because every insert is idempotent
(ON CONFLICT on a natural key), a message delivered twice after a crash is
harmless, which gives effectively-exactly-once results in the database.

Bad messages go to a dead-letter table instead of stopping the stream.
"""

import json
import signal

import psycopg2
import psycopg2.extras
from confluent_kafka import Consumer, KafkaError

from transit import config

running = True

POSITIONS_SQL = """
INSERT INTO vehicle_positions
    (vehicle_id, position_ts, trip_id, route_id, latitude, longitude, bearing, speed_mps)
VALUES %s
ON CONFLICT (vehicle_id, position_ts) DO NOTHING
"""

# Only overwrite a prediction with a NEWER one (messages can arrive out of order).
ARRIVALS_SQL = """
INSERT INTO trip_stop_arrivals
    (service_date, trip_id, stop_sequence, stop_id, route_id,
     predicted_arrival, reported_delay_secs, feed_ts)
VALUES %s
ON CONFLICT (service_date, trip_id, stop_sequence) DO UPDATE SET
    stop_id             = EXCLUDED.stop_id,
    route_id            = EXCLUDED.route_id,
    predicted_arrival   = EXCLUDED.predicted_arrival,
    reported_delay_secs = EXCLUDED.reported_delay_secs,
    feed_ts             = EXCLUDED.feed_ts,
    updated_at          = now()
WHERE trip_stop_arrivals.feed_ts < EXCLUDED.feed_ts
"""


def _stop(*_):
    global running
    running = False


def make_consumer(bootstrap, group="transit-postgres-writer"):
    c = Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": group,
        "enable.auto.commit": False,      # we commit manually, after the DB write
        "auto.offset.reset": "earliest",
    })
    c.subscribe([config.TOPIC_POSITIONS, config.TOPIC_TRIP_UPDATES])
    return c


def to_rows(messages):
    """Split a Kafka batch into DB rows. Returns (positions, arrivals, dead_letters)."""
    positions, arrivals, dead = {}, {}, []
    for m in messages:
        topic = m.topic()
        raw = m.value()
        try:
            e = json.loads(raw)
            if topic == config.TOPIC_POSITIONS:
                row = (e["vehicle_id"], e["position_ts"], e.get("trip_id"), e.get("route_id"),
                       e["latitude"], e["longitude"], e.get("bearing"), e.get("speed_mps"))
                positions[(row[0], row[1])] = row
            elif topic == config.TOPIC_TRIP_UPDATES:
                if not e.get("service_date"):
                    raise ValueError("missing service_date")
                for s in e["stops"]:
                    key = (e["service_date"], e["trip_id"], s["stop_sequence"])
                    row = key + (s.get("stop_id"), e.get("route_id"), s.get("predicted_arrival"),
                                 s.get("delay_secs"), e["feed_ts"])
                    # within one batch keep only the newest prediction per stop
                    if key not in arrivals or arrivals[key][-1] < row[-1]:
                        arrivals[key] = row
        except (ValueError, KeyError, TypeError) as err:
            dead.append((topic, raw.decode("utf-8", "replace") if raw else None, repr(err)))
    return list(positions.values()), list(arrivals.values()), dead


def write_batch(conn, positions, arrivals, dead):
    with conn.cursor() as cur:
        if positions:
            psycopg2.extras.execute_values(cur, POSITIONS_SQL, positions, page_size=1000)
        if arrivals:
            psycopg2.extras.execute_values(cur, ARRIVALS_SQL, arrivals, page_size=1000)
        if dead:
            psycopg2.extras.execute_values(
                cur, "INSERT INTO dead_letters (topic, payload, error) VALUES %s", dead)
    conn.commit()


def process(consumer, conn, batch_size=500, timeout=1.0):
    """Consume one micro-batch. Returns number of messages handled."""
    msgs = consumer.consume(num_messages=batch_size, timeout=timeout)
    good = []
    for m in msgs:
        if m.error():
            if m.error().code() != KafkaError._PARTITION_EOF:
                print(f"kafka error: {m.error()}")
            continue
        good.append(m)
    if not good:
        return 0
    positions, arrivals, dead = to_rows(good)
    write_batch(conn, positions, arrivals, dead)       # 1) durable in Postgres
    consumer.commit(asynchronous=False)                 # 2) then mark as consumed
    return len(good)


def main():
    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    conn = psycopg2.connect(**config.pg_params())
    consumer = make_consumer(config.KAFKA_BOOTSTRAP)
    total = 0
    try:
        while running:
            n = process(consumer, conn)
            total += n
            if n:
                print(f"wrote {n} messages (total {total:,})")
    finally:
        consumer.close()
        conn.close()


if __name__ == "__main__":
    main()
