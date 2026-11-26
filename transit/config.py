import os

FEED_BASE = os.getenv("FEED_BASE", "https://svc.metrotransit.org/mtgtfs")
VEHICLE_POSITIONS_URL = os.getenv("VEHICLE_POSITIONS_URL", f"{FEED_BASE}/vehiclepositions.pb")
TRIP_UPDATES_URL = os.getenv("TRIP_UPDATES_URL", f"{FEED_BASE}/tripupdates.pb")
STATIC_GTFS_URL = os.getenv("STATIC_GTFS_URL", f"{FEED_BASE}/gtfs.zip")

POLL_SECONDS = int(os.getenv("POLL_SECONDS", "15"))
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")

TOPIC_POSITIONS = "transit.vehicle_positions"
TOPIC_TRIP_UPDATES = "transit.trip_updates"
TOPIC_DLQ = "transit.dead_letter"
TOPIC_PARTITIONS = int(os.getenv("TOPIC_PARTITIONS", "3"))

AGENCY_TZ = "America/Chicago"


def pg_params():
    return dict(
        host=os.getenv("PGHOST", "localhost"),
        port=int(os.getenv("PGPORT", "5432")),
        dbname=os.getenv("PGDATABASE", "transit"),
        user=os.getenv("PGUSER", "postgres"),
        password=os.getenv("PGPASSWORD", "postgres"),
    )
