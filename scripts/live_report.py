"""Prints a Markdown results report (used as the GitHub Actions run summary)."""

import psycopg2

from transit import config


def q(cur, sql):
    cur.execute(sql)
    return cur.fetchall()


def table(headers, rows):
    out = ["| " + " | ".join(headers) + " |", "|" + "---|" * len(headers)]
    for r in rows:
        out.append("| " + " | ".join("" if v is None else str(v) for v in r) + " |")
    return "\n".join(out)


conn = psycopg2.connect(**config.pg_params())
with conn, conn.cursor() as cur:
    (positions, vehicles, routes_seen, first_ping, last_ping) = q(cur, """
        select count(*), count(distinct vehicle_id), count(distinct route_id),
               min(position_ts), max(position_ts) from vehicle_positions""")[0]
    (arrivals, scored, on_time, avg_delay, late) = q(cur, """
        select count(*), count(delay_secs),
               round(100.0 * avg((delay_secs between -60 and 300)::int), 1),
               round(avg(delay_secs) / 60.0, 1),
               round(100.0 * avg((delay_secs > 300)::int), 1)
        from v_arrival_delays""")[0]
    lag, dead = q(cur, """select round(extract(epoch from avg(ingested_at - position_ts))::numeric, 1),
                                 (select count(*) from dead_letters) from vehicle_positions""")[0]
    worst = q(cur, """select route, route_long_name, stop_arrivals, on_time_pct, avg_delay_min, p90_delay_min
                      from v_route_on_time where stop_arrivals >= 30 order by on_time_pct, avg_delay_min desc limit 10""")
    best = q(cur, """select route, route_long_name, stop_arrivals, on_time_pct, avg_delay_min
                     from v_route_on_time where stop_arrivals >= 30 order by on_time_pct desc, avg_delay_min limit 5""")

print("# Live run results\n")
print(f"Window: **{first_ping:%Y-%m-%d %H:%M}** to **{last_ping:%H:%M} UTC**\n" if first_ping else "No vehicle data received.\n")
print("## Stream\n")
print(f"- **{positions:,}** GPS pings from **{vehicles:,}** vehicles on **{routes_seen}** routes")
print(f"- **{arrivals:,}** stop arrivals tracked, **{scored:,}** with a measurable delay")
print(f"- Average end-to-end lag (GPS ping to row in Postgres): **{lag} s**")
print(f"- Dead-lettered messages: **{dead}**")
print("\n## Reliability\n")
print(f"- On time (no more than 1 min early or 5 min late): **{on_time}%**")
print(f"- Late by more than 5 min: **{late}%**")
print(f"- Average delay: **{avg_delay} min**")
print("\n## Least reliable routes (30+ arrivals)\n")
print(table(["Route", "Name", "Arrivals", "On-time %", "Avg delay (min)", "p90 delay (min)"], worst))
print("\n## Most reliable routes\n")
print(table(["Route", "Name", "Arrivals", "On-time %", "Avg delay (min)"], best))
