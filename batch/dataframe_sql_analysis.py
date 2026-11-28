"""
dataframe_sql_analysis.py - the same history with the DataFrame API and Spark SQL.

Input : data/clean_history.csv  (made by scripts/export_history.sh)
Run   : .venv/bin/spark-submit batch/dataframe_sql_analysis.py

1. peak hour of day     (Spark SQL on a temp view)
2. device breakdown     (DataFrame API: groupBy / agg / window function)
3. top spikes           (Spark SQL: compare each reading with the median of the
                         same device at the same hour of day)
"""
import os

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (BooleanType, DoubleType, IntegerType, StringType,
                               StructType, TimestampType)

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
INPUT = os.path.join(PROJECT_DIR, "data", "clean_history.csv")

spark = (SparkSession.builder.appName("EnergyBatchSQL").master("local[*]")
         .config("spark.sql.session.timeZone", "Africa/Cairo")
         .config("spark.sql.shuffle.partitions", "4")
         .getOrCreate())
spark.sparkContext.setLogLevel('WARN')

# An explicit schema is faster and safer than inferSchema (no extra pass, no guessing).
schema = (StructType()
          .add("reading_id", StringType()).add("event_time", TimestampType())
          .add("site_id", StringType()).add("site_type", StringType())
          .add("city", StringType()).add("device_id", StringType())
          .add("device_name", StringType()).add("power_kw", DoubleType())
          .add("energy_kwh", DoubleType()).add("voltage_v", DoubleType())
          .add("voltage_status", StringType()).add("solar_kwh", DoubleType())
          .add("net_grid_kw", DoubleType()).add("hour_of_day", IntegerType())
          .add("day_of_week", StringType()).add("is_peak_hour", BooleanType()))

df = (spark.read
      .option("header", True)
      .option("timestampFormat", "yyyy-MM-dd HH:mm:ssX")   # e.g. 2026-11-01 18:00:00+02
      .schema(schema)
      .csv(INPUT))
df.createOrReplaceTempView("readings")
print(f"Loaded {df.count()} clean readings")

# ---- 1. Peak hour of day (SQL) ------------------------------------------------
print("\n=== 1. Average kWh per hour of day, all sites (SQL) ===")
spark.sql("""
    SELECT hour_of_day,
           ROUND(SUM(energy_kwh) / COUNT(DISTINCT to_date(event_time)), 2) AS avg_kwh_per_day,
           RANK() OVER (ORDER BY SUM(energy_kwh) DESC)                    AS rank
    FROM readings
    GROUP BY hour_of_day
    ORDER BY rank
""").show(24)

print("=== Peak hour of each site type (SQL) ===")
spark.sql("""
    WITH per_hour AS (
        SELECT site_type, hour_of_day, SUM(energy_kwh) AS kwh
        FROM readings GROUP BY site_type, hour_of_day
    )
    SELECT site_type, hour_of_day AS peak_hour, ROUND(kwh, 1) AS total_kwh
    FROM (SELECT *, RANK() OVER (PARTITION BY site_type ORDER BY kwh DESC) AS r FROM per_hour)
    WHERE r = 1
""").show()

# ---- 2. Device breakdown (DataFrame API) -------------------------------------
print("=== 2. Device breakdown per site (DataFrame API) ===")
per_device = (df.groupBy("site_id", "device_name")
              .agg(F.round(F.sum("energy_kwh"), 2).alias("kwh"),
                   F.round(F.avg("power_kw"), 3).alias("avg_kw")))
site_total = Window.partitionBy("site_id")
(per_device
 .withColumn("share_pct", F.round(100 * F.col("kwh") / F.sum("kwh").over(site_total), 1))
 .orderBy("site_id", F.desc("kwh"))
 .show(30, truncate=False))

# ---- 3. Top spikes (SQL) ------------------------------------------------------
print("=== 3. Top 10 spikes: reading vs median of same device & hour of day (SQL) ===")
spark.sql("""
    WITH baseline AS (
        SELECT device_id, hour_of_day, percentile_approx(power_kw, 0.5) AS median_kw
        FROM readings GROUP BY device_id, hour_of_day
    )
    SELECT date_format(r.event_time, 'yyyy-MM-dd HH:mm') AS time_local, r.site_id, r.device_name,
           ROUND(r.power_kw, 3) AS power_kw, ROUND(b.median_kw, 3) AS usual_kw,
           ROUND(r.power_kw / b.median_kw, 1) AS ratio
    FROM readings r JOIN baseline b
      ON r.device_id = b.device_id AND r.hour_of_day = b.hour_of_day
    WHERE b.median_kw > 0 AND r.power_kw - b.median_kw >= 0.1
    ORDER BY ratio DESC
    LIMIT 10
""").show(truncate=False)

spark.stop()
