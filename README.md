# Twin Cities Transit: Real-Time Streaming Pipeline

![CI](https://github.com/seanlanning/transit-stream-pipeline/actions/workflows/ci.yml/badge.svg)

A real-time pipeline that streams **live Metro Transit data** (every bus and light-rail train in the Twin Cities) through **Apache Kafka** into **PostgreSQL**, and answers in real time:

- **Where is every vehicle right now?**
- **Which routes run late, and how late?**
- **What time of day is service least reliable?**

Data refreshes every 15 seconds from Metro Transit's public GTFS-realtime feeds. No API key is needed.

## Latest live run

![Live run results](results/live-results.png)

Real Metro Transit data, real Kafka broker (Dec 11, 2026, 26 minutes): **58,889** GPS pings from **572** buses and trains on **117** routes, **0** dead-lettered messages, and about **25 seconds** median from GPS ping to row in Postgres. **81%** of 7,400+ stop arrivals were on time. Full numbers, including the least and most reliable routes, are in [results/SUMMARY.md](results/SUMMARY.md). Re-run any time from **Actions → Live run → Run workflow**.

## Architecture

```mermaid
flowchart LR
    MT[Metro Transit<br/>GTFS-realtime<br/>protobuf feeds] -->|poll every 15s| P[Producer<br/>decode + publish]
    P -->|key: vehicle_id| T1[[transit.vehicle_positions]]
    P -->|key: trip_id| T2[[transit.trip_updates]]
    T1 & T2 --> C[Consumer<br/>micro-batches]
    C -->|idempotent upserts| PG[(PostgreSQL)]
    C -.->|bad messages| DLQ[(dead_letters)]
    S[Static GTFS<br/>schedule zip] --> PG
    PG --> V[SQL views<br/>delay + on-time]
    V --> D[Streamlit<br/>live dashboard]
    subgraph Kafka - KRaft
    T1
    T2
    end
```

**Stack:** Python · Apache Kafka 4 (KRaft) · PostgreSQL 16 · Streamlit · Docker Compose · GitHub Actions CI

## Streaming concepts shown

| Concept | How it's done here |
|---|---|
| **Event keys and ordering** | Positions keyed by `vehicle_id` and predictions by `trip_id`, so each vehicle's events stay in order on one partition |
| **Idempotent producer** | `enable.idempotence=true`, `acks=all`: broker retries never create duplicates |
| **Change detection** | A feed snapshot whose header timestamp hasn't changed is skipped instead of re-published |
| **At-least-once + idempotent sink** | Offsets are committed to Kafka **only after** the Postgres transaction commits. Every insert is an upsert on a natural key, so a re-delivered message after a crash changes nothing (effectively exactly-once) |
| **Out-of-order handling** | An arrival prediction only overwrites the stored one if it's **newer** (`WHERE feed_ts < EXCLUDED.feed_ts`) |
| **Dead-letter handling** | Malformed messages are saved to `dead_letters` with the error, and the stream keeps running |
| **Stream health** | `v_pipeline_health` tracks freshness and end-to-end lag (GPS ping → row in Postgres) |

## How delay is calculated

Some agencies publish delay directly in the live feed, and some only publish a predicted arrival time. The pipeline handles both:

```
delay = reported delay, if the feed has one
      = predicted arrival - scheduled arrival (from the static GTFS schedule), otherwise
```

Each trip stop keeps its **latest** prediction. Once the bus has passed the stop, that last prediction is the best estimate of when it actually arrived. **On time** uses the common transit-industry window: no more than **1 minute early or 5 minutes late**.

Schedule edge case handled: GTFS times can pass 24:00 (`25:10:00` = 1:10am for a trip on the previous service day), so they're stored as seconds after midnight.

## Data model

| Table / view | What it holds |
|---|---|
| `vehicle_positions` | Every GPS ping, unique on `(vehicle_id, position_ts)` |
| `trip_stop_arrivals` | Latest arrival prediction per `(service_date, trip_id, stop_sequence)` |
| `routes`, `stops`, `stop_times` | Published schedule from static GTFS |
| `dead_letters` | Messages that failed to parse |
| `v_arrival_delays` | Delay in seconds for every stop already reached |
| `v_route_on_time` | On-time %, late %, average and p90 delay per route |
| `v_delay_by_hour` | Reliability by hour of day |
| `v_live_vehicles` | Latest position of every vehicle active in the last 5 minutes |
| `v_pipeline_health` | Data freshness, lag and dead-letter count |

## Run it

You need **Docker Desktop**.

```bash
git clone https://github.com/seanlanning/transit-stream-pipeline.git
cd transit-stream-pipeline
docker compose up -d --build
```

| Open | What you'll see |
|---|---|
| **http://localhost:8501** | Live dashboard: vehicle map, on-time %, least reliable routes |
| **http://localhost:8081** | Kafka UI: topics, partitions, live messages, consumer lag |

Vehicles appear within about 30 seconds. Route reliability stats build up over the first 10–15 minutes as buses pass stops.

Query directly on `localhost:5434` (user and password `postgres`, database `transit`):

```sql
select route, route_long_name, stop_arrivals, on_time_pct, avg_delay_min, p90_delay_min
from v_route_on_time
where stop_arrivals >= 50
order by on_time_pct
limit 10;
```

Stop everything with `docker compose down`. Add `-v` to also delete the collected data.

## Tests

```bash
pip install -r requirements-dev.txt
pytest -q tests        # needs a local Postgres (PGHOST etc.)
```

The end-to-end test runs the **real producer and consumer code over the Kafka protocol** against librdkafka's built-in mock Kafka cluster, so it needs no Docker. It checks:

- feed → Kafka → Postgres → views produce the right delays and on-time %
- an unchanged feed isn't re-published
- a corrupted message goes to the dead-letter table without stopping the consumer
- replaying every message from the start (a new consumer group) creates **zero** duplicates
- an older prediction arriving late never overwrites a newer one

CI runs all of this on every push.

## Notes

- Data: [Metro Transit GTFS-realtime](https://svc.metrotransit.org/) public feeds.
- Storage: `vehicle_positions` grows by a few million rows per day of continuous running. Fine for a demo; production would partition by day and roll up older data.

## Next steps

- Partition `vehicle_positions` by day and add a retention job
- Weather join: does snow move on-time %?
- Alert when a route's on-time % drops below a threshold in the last hour
