"""Polls Metro Transit's live feeds and publishes every update to Kafka.

  vehicle positions -> transit.vehicle_positions  (key = vehicle_id)
  trip predictions  -> transit.trip_updates       (key = trip_id)

Keying by vehicle/trip keeps each vehicle's events in order on one partition.
A feed whose header timestamp hasn't changed since the last poll is skipped,
so we never publish the same snapshot twice.
"""

import json
import signal
import time

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from transit import config, feeds

running = True


def _stop(*_):
    global running
    running = False


def ensure_topics(bootstrap):
    admin = AdminClient({"bootstrap.servers": bootstrap})
    existing = set(admin.list_topics(timeout=15).topics)
    new = [NewTopic(t, num_partitions=config.TOPIC_PARTITIONS, replication_factor=1)
           for t in (config.TOPIC_POSITIONS, config.TOPIC_TRIP_UPDATES, config.TOPIC_DLQ)
           if t not in existing]
    for topic, fut in admin.create_topics(new).items():
        try:
            fut.result()
            print(f"created topic {topic}")
        except Exception as e:  # already exists (race) is fine
            print(f"topic {topic}: {e}")


def make_producer(bootstrap):
    return Producer({
        "bootstrap.servers": bootstrap,
        "enable.idempotence": True,      # no duplicates from producer retries
        "acks": "all",
        "compression.type": "zstd",
        "linger.ms": 50,                 # small batching window = better throughput
    })


def publish(producer, topic, events, key_field):
    failed = []

    def on_delivery(err, msg):
        if err:
            failed.append(err)

    for e in events:
        producer.produce(topic, key=str(e[key_field]), value=json.dumps(e), on_delivery=on_delivery)
        producer.poll(0)
    producer.flush(30)
    if failed:
        print(f"{len(failed)} deliveries failed to {topic}: {failed[0]}")
    return len(events) - len(failed)


def poll_once(producer, last_seen):
    """Fetch both feeds, publish anything new. Returns updated last_seen."""
    for name, url, parse, topic, key in (
        ("positions", config.VEHICLE_POSITIONS_URL, feeds.vehicle_positions, config.TOPIC_POSITIONS, "vehicle_id"),
        ("trips", config.TRIP_UPDATES_URL, feeds.trip_updates, config.TOPIC_TRIP_UPDATES, "trip_id"),
    ):
        try:
            feed = feeds.fetch_feed(url)
        except Exception as e:
            print(f"{name}: fetch failed ({e}); will retry next poll")
            continue
        if feed.header.timestamp == last_seen.get(name):
            continue
        last_seen[name] = feed.header.timestamp
        sent = publish(producer, topic, parse(feed), key)
        print(f"{name}: published {sent} events (feed ts {feed.header.timestamp})")
    return last_seen


def main():
    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    ensure_topics(config.KAFKA_BOOTSTRAP)
    producer = make_producer(config.KAFKA_BOOTSTRAP)
    last_seen = {}
    print(f"polling every {config.POLL_SECONDS}s -> {config.KAFKA_BOOTSTRAP}")
    while running:
        started = time.time()
        last_seen = poll_once(producer, last_seen)
        time.sleep(max(0, config.POLL_SECONDS - (time.time() - started)))
    producer.flush(30)


if __name__ == "__main__":
    main()
