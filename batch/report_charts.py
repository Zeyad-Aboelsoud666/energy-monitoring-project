"""
report_charts.py - read the results Spark stored in PostgreSQL and save PNG
charts for the report in output/charts/.

Run: .venv/bin/python batch/report_charts.py

  01_hourly_load_curve.png   average kWh per local hour, per site type (peak hours)
  02_device_share.png        share of total energy per device
  03_spike_timeline.png      power spikes and voltage alerts over time, per site
  04_solar_vs_consumption.png  hourly consumption vs solar for the solar sites
"""
import os

import matplotlib
matplotlib.use("Agg")                    # draw to files, no window needed
import matplotlib.pyplot as plt
import pandas as pd
import psycopg2

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(PROJECT_DIR, "output", "charts")
os.makedirs(OUT, exist_ok=True)

conn = psycopg2.connect(host=os.environ.get("PGHOST", "localhost"),
                        dbname=os.environ.get("PGDATABASE", "energy_db"),
                        user=os.environ.get("PGUSER", os.environ.get("USER")))


def query(sql):
    with conn.cursor() as cur:
        cur.execute("SET timezone TO 'Africa/Cairo'")
        cur.execute(sql)
        return pd.DataFrame(cur.fetchall(), columns=[d[0] for d in cur.description])


def save(fig, name):
    path = os.path.join(OUT, name)
    fig.tight_layout()
    fig.savefig(path, dpi=130)
    plt.close(fig)
    print("saved", os.path.relpath(path, PROJECT_DIR))


# ---- 1. Hourly load curve -----------------------------------------------------
hourly = query("""
    SELECT site_type, hour_of_day,
           sum(total_kwh) / count(DISTINCT (window_start AT TIME ZONE 'Africa/Cairo')::date)
                          / count(DISTINCT site_id) AS kwh_per_site
    FROM hourly_consumption GROUP BY site_type, hour_of_day ORDER BY hour_of_day""")
# Homes use ~20x less than factories, so they get their own panel (own y scale).
fig, (ax_big, ax_home) = plt.subplots(1, 2, figsize=(12, 4.5))
for ax, types in ((ax_big, ["Building", "Factory"]), (ax_home, ["Home"])):
    for site_type in types:
        part = hourly[hourly["site_type"] == site_type]
        ax.plot(part["hour_of_day"], part["kwh_per_site"].astype(float), marker="o", label=site_type)
    ax.axvspan(18, 22, color="orange", alpha=0.15, label="evening peak 18-22")
    ax.set(xlabel="Hour of day (Cairo time)", ylabel="kWh in that hour", xticks=range(0, 24, 2))
    ax.grid(alpha=0.3)
    ax.legend()
ax_big.set_title("Buildings and factories (kWh per site)")
ax_home.set_title("Homes (kWh per site)")
save(fig, "01_hourly_load_curve.png")

# ---- 2. Device share ----------------------------------------------------------
devices = query("SELECT device_name, total_kwh, share_pct FROM v_top_devices")
fig, ax = plt.subplots(figsize=(9, 5))
ax.barh(devices["device_name"][::-1], devices["total_kwh"].astype(float)[::-1], color="#4C72B0")
for i, (kwh, pct) in enumerate(zip(devices["total_kwh"][::-1], devices["share_pct"][::-1])):
    ax.text(float(kwh), i, f"  {pct}%", va="center", fontsize=8)
ax.set(title="Energy by device (all sites, all days)", xlabel="kWh")
save(fig, "02_device_share.png")

# ---- 3. Spike timeline --------------------------------------------------------
alerts = query("SELECT event_time, site_id, alert_type, power_kw, ratio FROM spike_alerts ORDER BY event_time")
fig, ax = plt.subplots(figsize=(10, 4.5))
sites = sorted(alerts["site_id"].unique()) if len(alerts) else []
markers = {"power_spike": ("o", "red"), "voltage_outage": ("x", "black"),
           "voltage_sag": ("v", "purple"), "voltage_surge": ("^", "green")}
for alert_type, (marker, color) in markers.items():
    part = alerts[alerts["alert_type"] == alert_type]
    if len(part):
        ax.scatter(part["event_time"], part["site_id"].map(sites.index), marker=marker,
                   color=color, label=f"{alert_type} ({len(part)})", s=40)
ax.set_yticks(range(len(sites)), sites)
ax.set(title="Alerts over time", xlabel="Time (Cairo)")
ax.grid(alpha=0.3)
ax.legend(loc="upper left", fontsize=8)
fig.autofmt_xdate()
save(fig, "03_spike_timeline.png")

# ---- 4. Solar vs consumption -------------------------------------------------
renew = query("""
    SELECT window_start, site_id, consumption_kwh, solar_kwh FROM renewable_summary
    WHERE site_id IN (SELECT site_id FROM renewable_summary GROUP BY site_id HAVING sum(solar_kwh) > 0)
    ORDER BY window_start""")
solar_sites = sorted(renew["site_id"].unique())
fig, axes = plt.subplots(len(solar_sites), 1, figsize=(10, 2.2 * max(len(solar_sites), 1)), sharex=True,
                         squeeze=False)
for ax, site in zip(axes[:, 0], solar_sites):
    part = renew[renew["site_id"] == site]
    ax.plot(part["window_start"], part["consumption_kwh"].astype(float), label="consumption", color="#C44E52")
    ax.fill_between(part["window_start"], part["solar_kwh"].astype(float), alpha=0.4,
                    label="solar", color="#DDAA33")
    ax.set_ylabel(site)
    ax.grid(alpha=0.3)
axes[0, 0].set_title("Hourly consumption vs solar output (kWh) - sites with solar panels")
axes[0, 0].legend(loc="upper right", fontsize=8)
fig.autofmt_xdate()
save(fig, "04_solar_vs_consumption.png")

conn.close()
