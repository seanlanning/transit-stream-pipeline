"""Loads the published schedule (static GTFS zip) into Postgres.

Routes and stops give names and locations; stop_times gives the scheduled
arrival used to calculate delay when the live feed only provides predicted times.
Run once at startup, then daily (schedules change on service-change dates).
"""

import csv
import io
import sys
import zipfile

import psycopg2
import requests

from transit import config


def gtfs_time_to_secs(t):
    """'25:10:00' -> 90600. GTFS allows hours >= 24 for after-midnight trips."""
    if not t:
        return None
    h, m, s = (int(x) for x in t.strip().split(":"))
    return h * 3600 + m * 60 + s


def _read(z, name):
    with z.open(name) as f:
        yield from csv.DictReader(io.TextIOWrapper(f, encoding="utf-8-sig"))


def _copy(cur, table, cols, rows):
    buf = io.StringIO()
    w = csv.writer(buf)
    n = 0
    for r in rows:
        w.writerow(["" if v is None else v for v in r])
        n += 1
    buf.seek(0)
    cur.execute(f"TRUNCATE {table}")
    cur.copy_expert(f"COPY {table} ({', '.join(cols)}) FROM STDIN WITH (FORMAT csv, NULL '')", buf)
    return n


def load(zip_bytes, conn):
    z = zipfile.ZipFile(io.BytesIO(zip_bytes))
    with conn.cursor() as cur:
        n_routes = _copy(cur, "routes", ["route_id", "route_short_name", "route_long_name", "route_type"],
                         ((r["route_id"], r.get("route_short_name"), r.get("route_long_name"),
                           r.get("route_type") or None) for r in _read(z, "routes.txt")))
        n_stops = _copy(cur, "stops", ["stop_id", "stop_name", "stop_lat", "stop_lon"],
                        ((r["stop_id"], r.get("stop_name"), r.get("stop_lat") or None,
                          r.get("stop_lon") or None) for r in _read(z, "stops.txt")))
        n_times = _copy(cur, "stop_times", ["trip_id", "stop_sequence", "stop_id", "scheduled_arrival_secs"],
                        ((r["trip_id"], r["stop_sequence"], r.get("stop_id"),
                          gtfs_time_to_secs(r.get("arrival_time") or r.get("departure_time")))
                         for r in _read(z, "stop_times.txt")))
    conn.commit()
    print(f"static GTFS: {n_routes} routes, {n_stops:,} stops, {n_times:,} stop_times")


def main():
    if len(sys.argv) > 1:
        data = open(sys.argv[1], "rb").read()
    else:
        r = requests.get(config.STATIC_GTFS_URL, timeout=120)
        r.raise_for_status()
        data = r.content
    conn = psycopg2.connect(**config.pg_params())
    try:
        load(data, conn)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
