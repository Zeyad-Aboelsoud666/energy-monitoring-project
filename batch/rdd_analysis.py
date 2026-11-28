"""
rdd_analysis.py - Spark Core (RDD) analysis of the clean history.

Input : data/clean_history.csv  (made by scripts/export_history.sh)
Run   : .venv/bin/spark-submit batch/rdd_analysis.py

Shows the course concepts:
  * narrow transformations (map, filter): each output partition depends on ONE
    input partition -> no data moves between machines, same stage.
  * wide transformations (reduceByKey, sortBy, join): records with the same key
    must meet in one partition -> SHUFFLE -> Spark starts a NEW STAGE there.
  * nothing runs until an ACTION (collect, take, count) - the DAG is lazy.
"""
import os
from operator import add

from pyspark import SparkConf, SparkContext

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
INPUT = os.path.join(PROJECT_DIR, "data", "clean_history.csv")

conf = SparkConf().setAppName("EnergyRDD").setMaster("local[*]")
sc = SparkContext(conf=conf)
sc.setLogLevel('WARN')

# Column positions in clean_history.csv
SITE, DEVICE_NAME, ENERGY, HOUR, DOW = 2, 6, 8, 13, 14

# ---- Stage 1 (narrow only: textFile -> filter -> map) -----------------------
lines = sc.textFile(INPUT)                                  # one element = one line
header = lines.first()                                      # ACTION (small job)
rows = (lines
        .filter(lambda line: line != header)                # NARROW: drop header
        .map(lambda line: line.split(","))                  # NARROW: line -> list of fields
        .filter(lambda f: f[ENERGY] != ""))                 # NARROW: keep rows with energy
rows.cache()   # reused by every analysis below -> keep it in memory

# ---- 1. Energy per hour of day -> peak hours --------------------------------
hour_kwh = (rows
            .map(lambda f: (int(f[HOUR]), float(f[ENERGY])))   # NARROW: (hour, kWh)
            .reduceByKey(add))                                 # WIDE: shuffle by hour -> new stage
days = rows.map(lambda f: f[1][:10]).distinct().count()        # distinct = WIDE; count = ACTION
by_hour = sorted(hour_kwh.collect())                           # ACTION -> runs the job
print(f"\n=== Average kWh per hour of day (all 8 sites, {days} days) ===")
for hour, kwh in by_hour:
    print(f"{hour:02d}:00  {kwh / days:8.2f} kWh  " + "#" * int(kwh / days / 2))
top3 = hour_kwh.sortBy(lambda kv: kv[1], ascending=False).take(3)   # sortBy = WIDE
print("Peak hours:", ", ".join(f"{h:02d}:00 ({k / days:.1f} kWh/day)" for h, k in top3))

# ---- 2. Energy per device ---------------------------------------------------
device_kwh = (rows
              .map(lambda f: (f[DEVICE_NAME], float(f[ENERGY])))   # NARROW
              .reduceByKey(add)                                    # WIDE
              .sortBy(lambda kv: kv[1], ascending=False))          # WIDE
total = device_kwh.values().sum()                                  # ACTION
print("\n=== Energy by device ===")
for name, kwh in device_kwh.collect():
    print(f"{name:18} {kwh:9.1f} kWh  {100 * kwh / total:5.1f} %")

# ---- 3. Peak hour of every site ---------------------------------------------
site_hour = (rows
             .map(lambda f: ((f[SITE], int(f[HOUR])), float(f[ENERGY])))   # NARROW: key = (site, hour)
             .reduceByKey(add)                                              # WIDE
             .map(lambda kv: (kv[0][0], (kv[0][1], kv[1])))                 # NARROW: re-key by site
             .reduceByKey(lambda a, b: a if a[1] >= b[1] else b))           # WIDE: keep the max
print("\n=== Peak hour per site (total over all days) ===")
for site, (hour, kwh) in sorted(site_hour.collect()):
    print(f"{site}  {hour:02d}:00  {kwh:8.2f} kWh")

# ---- The DAG: each indentation level / "+-" is a shuffle = stage boundary ----
print("\n=== Lineage of site_hour (toDebugString) ===")
print(site_hour.toDebugString().decode())

sc.stop()
