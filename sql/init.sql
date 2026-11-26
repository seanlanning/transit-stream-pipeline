-- ===================================================================
-- Static GTFS: the published schedule (loaded once a day by static_gtfs.py)
-- ===================================================================
CREATE TABLE IF NOT EXISTS routes (
    route_id          TEXT PRIMARY KEY,
    route_short_name  TEXT,
    route_long_name   TEXT,
    route_type        INT
);

CREATE TABLE IF NOT EXISTS stops (
    stop_id    TEXT PRIMARY KEY,
    stop_name  TEXT,
    stop_lat   DOUBLE PRECISION,
    stop_lon   DOUBLE PRECISION
);

-- Scheduled arrival per trip and stop. GTFS times can pass 24:00 (e.g. 25:10:00
-- for a 1:10am trip that belongs to the previous service day), so they're stored
-- as seconds after midnight instead of TIME.
CREATE TABLE IF NOT EXISTS stop_times (
    trip_id                  TEXT,
    stop_sequence            INT,
    stop_id                  TEXT,
    scheduled_arrival_secs   INT,
    PRIMARY KEY (trip_id, stop_sequence)
);

-- ===================================================================
-- Real-time: written by the Kafka consumer
-- ===================================================================

-- Every GPS ping. (vehicle_id, position_ts) is unique, so a re-delivered
-- Kafka message is ignored instead of duplicated.
CREATE TABLE IF NOT EXISTS vehicle_positions (
    vehicle_id    TEXT        NOT NULL,
    position_ts   TIMESTAMPTZ NOT NULL,
    trip_id       TEXT,
    route_id      TEXT,
    latitude      DOUBLE PRECISION,
    longitude     DOUBLE PRECISION,
    bearing       REAL,
    speed_mps     REAL,
    ingested_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (vehicle_id, position_ts)
);
CREATE INDEX IF NOT EXISTS vehicle_positions_ts_idx ON vehicle_positions (position_ts DESC);

-- Latest arrival prediction per trip stop. Each feed refresh overwrites the
-- prediction, but only with newer data, so after a bus passes a stop the row
-- holds the last (most accurate) estimate of when it actually arrived.
CREATE TABLE IF NOT EXISTS trip_stop_arrivals (
    service_date        DATE        NOT NULL,
    trip_id             TEXT        NOT NULL,
    stop_sequence       INT         NOT NULL,
    stop_id             TEXT,
    route_id            TEXT,
    predicted_arrival   TIMESTAMPTZ,
    reported_delay_secs INT,
    feed_ts             TIMESTAMPTZ NOT NULL,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (service_date, trip_id, stop_sequence)
);

-- Messages the consumer couldn't parse, kept for inspection instead of crashing the stream.
CREATE TABLE IF NOT EXISTS dead_letters (
    id          BIGSERIAL PRIMARY KEY,
    topic       TEXT,
    payload     TEXT,
    error       TEXT,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ===================================================================
-- Analytics views (what the dashboard reads)
-- ===================================================================

-- Delay in seconds: use the agency's reported delay if present, otherwise
-- compare the prediction to the published schedule.
CREATE OR REPLACE VIEW v_arrival_delays AS
SELECT
    a.service_date,
    a.trip_id,
    a.stop_sequence,
    a.stop_id,
    coalesce(a.route_id, '?')                                        AS route_id,
    a.predicted_arrival,
    coalesce(
        a.reported_delay_secs,
        extract(epoch FROM a.predicted_arrival - (
            (a.service_date::timestamp + make_interval(secs => st.scheduled_arrival_secs))
            AT TIME ZONE 'America/Chicago'))::int
    )                                                                AS delay_secs
FROM trip_stop_arrivals a
LEFT JOIN stop_times st
       ON st.trip_id = a.trip_id AND st.stop_sequence = a.stop_sequence
WHERE a.predicted_arrival <= now();          -- only stops the bus has already reached

-- Industry-standard on-time window: no more than 1 min early, 5 min late.
CREATE OR REPLACE VIEW v_route_on_time AS
SELECT
    d.route_id,
    coalesce(r.route_short_name, d.route_id)                            AS route,
    r.route_long_name,
    count(*)                                                            AS stop_arrivals,
    round(100.0 * avg((d.delay_secs BETWEEN -60 AND 300)::int), 1)      AS on_time_pct,
    round(100.0 * avg((d.delay_secs > 300)::int), 1)                    AS late_pct,
    round(100.0 * avg((d.delay_secs < -60)::int), 1)                    AS early_pct,
    round(avg(d.delay_secs) / 60.0, 1)                                  AS avg_delay_min,
    round((percentile_cont(0.9) WITHIN GROUP (ORDER BY d.delay_secs) / 60.0)::numeric, 1)
                                                                        AS p90_delay_min
FROM v_arrival_delays d
LEFT JOIN routes r ON r.route_id = d.route_id
WHERE d.delay_secs IS NOT NULL
GROUP BY d.route_id, r.route_short_name, r.route_long_name;

CREATE OR REPLACE VIEW v_delay_by_hour AS
SELECT
    extract(hour FROM predicted_arrival AT TIME ZONE 'America/Chicago')::int AS hour_of_day,
    count(*)                                                                 AS stop_arrivals,
    round(avg(delay_secs) / 60.0, 2)                                         AS avg_delay_min,
    round(100.0 * avg((delay_secs BETWEEN -60 AND 300)::int), 1)             AS on_time_pct
FROM v_arrival_delays
WHERE delay_secs IS NOT NULL
GROUP BY 1;

-- Where every vehicle is right now (last 5 minutes only, so parked buses drop off).
CREATE OR REPLACE VIEW v_live_vehicles AS
SELECT DISTINCT ON (v.vehicle_id)
    v.vehicle_id, v.route_id, coalesce(r.route_short_name, v.route_id) AS route,
    v.trip_id, v.latitude, v.longitude, v.bearing, v.speed_mps, v.position_ts
FROM vehicle_positions v
LEFT JOIN routes r ON r.route_id = v.route_id
WHERE v.position_ts > now() - interval '5 minutes'
ORDER BY v.vehicle_id, v.position_ts DESC;

-- Pipeline health: how fresh is the data and how far behind is the stream?
CREATE OR REPLACE VIEW v_pipeline_health AS
SELECT
    (SELECT max(position_ts) FROM vehicle_positions)                       AS latest_position,
    (SELECT count(*) FROM vehicle_positions WHERE ingested_at > now() - interval '5 minutes')
                                                                           AS positions_last_5_min,
    (SELECT round(extract(epoch FROM avg(ingested_at - position_ts))::numeric, 1)
       FROM vehicle_positions WHERE ingested_at > now() - interval '5 minutes')
                                                                           AS avg_lag_secs,
    (SELECT count(*) FROM dead_letters)                                    AS dead_letters;
