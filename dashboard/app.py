"""Live Twin Cities transit dashboard. Refreshes itself every 30 seconds."""

import os

import pandas as pd
import psycopg2
import streamlit as st

st.set_page_config(page_title="Twin Cities Transit Live", page_icon="🚌", layout="wide")


def query(sql):
    conn = psycopg2.connect(
        host=os.getenv("PGHOST", "localhost"), port=int(os.getenv("PGPORT", "5432")),
        dbname=os.getenv("PGDATABASE", "transit"), user=os.getenv("PGUSER", "postgres"),
        password=os.getenv("PGPASSWORD", "postgres"))
    try:
        return pd.read_sql(sql, conn)
    finally:
        conn.close()


def delay_color(delay_min):
    if pd.isna(delay_min):
        return "#9ca3af"          # gray: no prediction yet
    if delay_min > 5:
        return "#dc2626"          # red: late
    if delay_min < -1:
        return "#f59e0b"          # amber: early
    return "#16a34a"              # green: on time


st.title("🚌 Twin Cities Transit, Live")
st.caption("Metro Transit GTFS-realtime → Kafka → Postgres. On time = no more than 1 min early or 5 min late.")


@st.fragment(run_every=30)
def live():
    health = query("SELECT * FROM v_pipeline_health").iloc[0]
    vehicles = query("""
        SELECT v.*, round(d.delay_secs / 60.0, 1) AS delay_min
        FROM v_live_vehicles v
        LEFT JOIN LATERAL (
            SELECT delay_secs FROM v_arrival_delays a
            WHERE a.trip_id = v.trip_id ORDER BY a.predicted_arrival DESC LIMIT 1
        ) d ON true
    """)
    routes = query("SELECT * FROM v_route_on_time WHERE stop_arrivals >= 20 ORDER BY on_time_pct")
    hours = query("SELECT * FROM v_delay_by_hour ORDER BY hour_of_day")

    overall = query("""
        SELECT round(100.0 * avg((delay_secs BETWEEN -60 AND 300)::int), 1) AS on_time_pct,
               round(avg(delay_secs) / 60.0, 1) AS avg_delay_min,
               count(*) AS arrivals
        FROM v_arrival_delays WHERE delay_secs IS NOT NULL
    """).iloc[0]

    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Vehicles live", f"{len(vehicles):,}")
    c2.metric("On-time %", f"{overall.on_time_pct or 0}%")
    c3.metric("Avg delay", f"{overall.avg_delay_min or 0} min")
    c4.metric("Stop arrivals tracked", f"{int(overall.arrivals):,}")
    c5.metric("Stream lag", f"{health.avg_lag_secs or 0} s",
              help="Average time from GPS ping to row in Postgres, last 5 minutes")

    left, right = st.columns([3, 2])
    with left:
        st.subheader("Where every bus and train is right now")
        if len(vehicles):
            vehicles["color"] = vehicles["delay_min"].map(delay_color)
            st.map(vehicles, latitude="latitude", longitude="longitude", color="color", size=60)
            st.caption("🟢 on time  🔴 5+ min late  🟠 early  ⚪ no prediction")
        else:
            st.info("Waiting for the first vehicle positions…")
    with right:
        st.subheader("Least reliable routes")
        if len(routes):
            st.bar_chart(routes.head(15).set_index("route")[["on_time_pct"]], horizontal=True)
        else:
            st.info("Collecting arrivals. Route stats appear after a few minutes.")

    st.subheader("Average delay by hour of day")
    if len(hours):
        st.line_chart(hours.set_index("hour_of_day")[["avg_delay_min"]])

    with st.expander("Route table"):
        st.dataframe(routes, hide_index=True, width="stretch")

    st.caption(f"Latest GPS ping: {health.latest_position} · dead letters: {health.dead_letters}")


live()
