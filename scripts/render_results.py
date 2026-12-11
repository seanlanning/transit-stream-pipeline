"""Renders the live-run results card (results/live-results.png) and summary
(results/SUMMARY.md) from Postgres after a live streaming run."""

import datetime as dt
import html as h
import os
import subprocess
from pathlib import Path

import psycopg2
from playwright.sync_api import sync_playwright

from transit import config

OUT = Path("results")
OUT.mkdir(exist_ok=True)

conn = psycopg2.connect(**config.pg_params())
with conn, conn.cursor() as cur:
    cur.execute("""select count(*), count(distinct vehicle_id), count(distinct route_id),
                          extract(epoch from max(position_ts) - min(position_ts)) / 60
                   from vehicle_positions""")
    pings, vehicles, routes, minutes = cur.fetchone()
    cur.execute("""select count(delay_secs),
                          round(100.0 * avg((delay_secs between -60 and 300)::int), 1),
                          round(avg(delay_secs) / 60.0, 1)
                   from v_arrival_delays""")
    arrivals, on_time, avg_delay = cur.fetchone()
    cur.execute("""select round(extract(epoch from percentile_cont(0.5) within group
                          (order by ingested_at - position_ts))::numeric, 1) from vehicle_positions""")
    lag = cur.fetchone()[0]
    cur.execute("""select route, on_time_pct, avg_delay_min from v_route_on_time
                   where stop_arrivals >= 30 order by on_time_pct, avg_delay_min desc limit 4""")
    worst = cur.fetchall()
conn.close()

today = dt.date.today().strftime("%b %-d, %Y").upper()
worst_rows = "".join(
    f"<tr><td>{h.escape(str(r))}</td><td>{p}%</td><td>{d} min</td></tr>" for r, p, d in worst
) or "<tr><td colspan=3>Not enough arrivals yet</td></tr>"

page_html = f"""<!doctype html><html><head><meta charset="utf-8"><style>
*{{box-sizing:border-box;margin:0;padding:0}}
body{{width:1200px;height:627px;background:#0b1020;font-family:'Inter','Segoe UI',Arial,sans-serif;color:#e5e7eb;overflow:hidden}}
.c{{position:relative;width:1200px;height:627px;padding:44px 56px;background:radial-gradient(900px 420px at 100% 0%,#22c55e22 0%,transparent 60%),#0b1020}}
.g{{position:absolute;inset:0;background-image:linear-gradient(#ffffff08 1px,transparent 1px),linear-gradient(90deg,#ffffff08 1px,transparent 1px);background-size:40px 40px}}
.k{{position:relative;font-size:15px;font-weight:700;letter-spacing:.14em;color:#22c55e}}
h1{{position:relative;font-size:40px;font-weight:800;color:#fff;margin-top:8px}}
.s{{position:relative;font-size:18px;color:#9ca3af;margin-top:8px}}
.stats{{position:relative;display:flex;gap:16px;margin-top:28px}}
.st{{flex:1;background:#121a35;border:1.5px solid #2a3560;border-radius:14px;padding:18px 20px}}
.st b{{display:block;font-size:42px;color:#fff;font-weight:800}}
.st span{{font-size:15px;color:#94a3b8}}
.st.hl{{border-color:#22c55e;box-shadow:0 0 0 3px #22c55e22}} .st.hl b{{color:#22c55e}}
.low{{position:relative;margin-top:24px;display:flex;gap:16px}}
table{{flex:1;border-collapse:collapse;font-size:16px;background:#0f1630;border-radius:12px;overflow:hidden}}
th{{text-align:left;color:#94a3b8;font-weight:600;padding:9px 16px;border-bottom:1px solid #26304f}}
td{{padding:8px 16px;border-bottom:1px solid #1b2444}}
.note{{width:330px;background:#0f1630;border-left:3px solid #22c55e;border-radius:8px;padding:14px 16px;font-size:15px;color:#cbd5e1;line-height:1.45}}
.f{{position:absolute;left:56px;right:56px;bottom:30px;display:flex;justify-content:space-between;font-size:15px;color:#94a3b8}}
</style></head><body><div class="c"><div class="g"></div>
<div class="k">LIVE RUN · {today} · REAL METRO TRANSIT DATA THROUGH KAFKA</div>
<h1>Twin Cities Transit Streaming Pipeline</h1>
<div class="s">{minutes or 0:.0f} minutes of live buses and trains, streamed every 15 seconds.</div>
<div class="stats">
 <div class="st"><b>{vehicles:,}</b><span>vehicles tracked on {routes} routes</span></div>
 <div class="st"><b>{pings:,}</b><span>GPS pings streamed</span></div>
 <div class="st hl"><b>{on_time if on_time is not None else '–'}%</b><span>on time across {arrivals:,} stop arrivals</span></div>
 <div class="st"><b>{lag if lag is not None else '–'} s</b><span>median lag, GPS ping to database</span></div>
</div>
<div class="low">
 <table><tr><th>Least reliable routes</th><th>On time</th><th>Avg delay</th></tr>{worst_rows}</table>
 <div class="note">On time = no more than 1 min early or 5 min late. Snapshot from one {minutes or 0:.0f}-minute window, not a long-term average.</div>
</div>
<div class="f"><span>Kafka · PostgreSQL · Python · Streamlit · Docker · GitHub Actions</span><span>github.com/seanlanning/transit-stream-pipeline</span></div>
</div></body></html>"""

with sync_playwright() as p:
    browser = p.chromium.launch(executable_path=os.getenv("CHROME_PATH") or None)
    page = browser.new_page(viewport={"width": 1200, "height": 627}, device_scale_factor=2)
    page.set_content(page_html)
    page.wait_for_timeout(300)
    page.screenshot(path=str(OUT / "live-results.png"))
    browser.close()

summary = subprocess.run(["python", "-m", "scripts.live_report"], capture_output=True, text=True, check=True).stdout
(OUT / "SUMMARY.md").write_text(summary)
print(f"wrote {OUT}/live-results.png and {OUT}/SUMMARY.md")
