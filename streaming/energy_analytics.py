"""
energy_analytics.py - STEPS 4-6: Spark Structured Streaming analytics.

Reads clean readings from Kafka topic energy-clean (written by NiFi) and runs
four streaming queries. Each query prints every micro-batch to the console
and stores it in PostgreSQL (foreachBatch + JDBC):

  peak       1-hour windows per site  -> total kWh, avg kW, peak hour  -> hourly_consumption
  devices    sliding windows per device -> kWh, avg kW, % of site      -> device_consumption
  spikes     every reading vs its device's baseline + voltage checks   -> readings_clean,
                                                                          spike_alerts, Kafka energy-alerts
  renewable  1-hour windows per site  -> consumption vs solar          -> renewable_summary

Run all four (normal):   ./scripts/run_spark.sh
Run one:                 ./scripts/run_spark.sh --query spikes
"""
import argparse
import os

from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.functions import col, window

from common import (CHECKPOINT_DIR, JDBC_PROPS, JDBC_URL, KAFKA_BOOTSTRAP, TOPIC_ALERTS,
                    get_spark, read_clean_stream, run_sql, upsert)

# ---- Tunable settings (explain these in the demo) ---------------------------
TRIGGER = "5 seconds"          # how often a micro-batch starts
DEVICE_WINDOW = "3 hours"      # device breakdown: window length ...
DEVICE_SLIDE = "1 hour"        # ... and how often a new window starts (sliding)
SPIKE_FACTOR = 1.8             # spike if power > baseline x 1.8 ...
MIN_SPIKE_DELTA_KW = 0.1       # ... and at least 0.1 kW above it (ignores tiny standby loads)
BASELINE_DAYS = 7              # baseline = median of the same device, same hour, last 7 days
VOLT_HOME = (207.0, 253.0)     # 230 V +-10 %  (homes and buildings)
VOLT_FACTORY = (342.0, 418.0)  # 380 V +-10 %  (factories use 3-phase 380 V)


def show(df, title, n=20):
    """Console output of a micro-batch (same idea as writeStream.format("console"))."""
    print(f"\n===== {title} =====")
    df.show(n, truncate=False)


# =============================================================================
# Query 1 - peak hours
# =============================================================================
def peak_hours(readings):
    # Tumbling 1-hour window: every reading belongs to exactly one hour.
    hourly = (readings
              .groupBy(window(col("event_time"), "1 hour"), col("site_id"), col("site_type"))
              .agg(F.round(F.sum("energy_kwh"), 4).alias("total_kwh"),
                   F.round(F.avg("power_kw"), 4).alias("avg_kw"),
                   F.round(F.max("power_kw"), 4).alias("max_kw"),
                   F.count("*").alias("readings"))
              .select(col("window.start").alias("window_start"),
                      col("window.end").alias("window_end"),
                      "site_id", "site_type", "total_kwh", "avg_kw", "max_kw", "readings",
                      F.hour(col("window.start")).alias("hour_of_day")))

    def write(batch_df, batch_id):
        if batch_df.isEmpty():
            return
        upsert(batch_df, "hourly_consumption", ["window_start", "site_id"])
        show(batch_df.orderBy("window_start", "site_id"), f"[peak] batch {batch_id}: updated hourly windows")

        # Rank the hours of each site/day and flag the peak. Ranking needs ALL
        # hours of the day, so we read them back from the table (a normal batch
        # DataFrame, where window functions like rank() are allowed).
        all_hours = batch_df.sparkSession.read.jdbc(JDBC_URL, "hourly_consumption", properties=JDBC_PROPS)
        day = F.to_date(col("window_start"))
        rank_w = Window.partitionBy("site_id", day).orderBy(col("total_kwh").desc())
        latest_day = all_hours.agg(F.max(day)).first()[0]
        peaks = (all_hours.where(day == latest_day)
                 .withColumn("rank", F.rank().over(rank_w))
                 .where(col("rank") == 1)
                 .select("site_id", "site_type", F.date_format("window_start", "yyyy-MM-dd HH:00").alias("peak_hour"),
                         "total_kwh", "avg_kw"))
        show(peaks.orderBy(col("total_kwh").desc()), f"[peak] peak hour per site on {latest_day}")

    return hourly.writeStream.outputMode("update").foreachBatch(write)


# =============================================================================
# Query 2 - device breakdown
# =============================================================================
def device_breakdown(readings):
    # Sliding window: 3 hours long, a new one every hour -> each reading is in
    # 3 windows ("energy per device over the last 3 hours, updated hourly").
    per_device = (readings
                  .groupBy(window(col("event_time"), DEVICE_WINDOW, DEVICE_SLIDE),
                           col("site_id"), col("device_name"))
                  .agg(F.round(F.sum("energy_kwh"), 4).alias("device_kwh"),
                       F.round(F.avg("power_kw"), 4).alias("avg_kw"),
                       F.count("*").alias("readings"))
                  .select(col("window.start").alias("window_start"),
                          col("window.end").alias("window_end"),
                          "site_id", "device_name", "device_kwh", "avg_kw", "readings"))

    def write(batch_df, batch_id):
        if batch_df.isEmpty():
            return
        # % share of the site total: a window function over the batch.
        site_w = Window.partitionBy("window_start", "window_end", "site_id")
        with_share = (batch_df
                      .withColumn("site_kwh", F.round(F.sum("device_kwh").over(site_w), 4))
                      .withColumn("share_pct", F.round(100 * col("device_kwh") / col("site_kwh"), 1)))
        upsert(with_share, "device_consumption", ["window_start", "window_end", "site_id", "device_name"])
        # A batch may hold only some devices of a window, so recompute the site
        # total and share from everything stored for the windows we touched.
        run_sql("""
            UPDATE device_consumption d
            SET site_kwh = s.total, share_pct = round((100 * d.device_kwh / NULLIF(s.total, 0))::numeric, 1)
            FROM (SELECT window_start, window_end, site_id, sum(device_kwh) AS total
                  FROM device_consumption
                  WHERE (window_start, window_end, site_id) IN
                        (SELECT window_start, window_end, site_id FROM stg_device_consumption)
                  GROUP BY window_start, window_end, site_id) s
            WHERE d.window_start = s.window_start AND d.window_end = s.window_end
              AND d.site_id = s.site_id""")
        show(with_share.orderBy("window_start", "site_id", col("share_pct").desc()),
             f"[devices] batch {batch_id}: kWh per device ({DEVICE_WINDOW} windows, every {DEVICE_SLIDE})", 30)

    return per_device.writeStream.outputMode("update").foreachBatch(write)


# =============================================================================
# Query 3 - spike detection (+ store every clean reading)
# =============================================================================
def spike_detection(readings):
    def write(batch_df, batch_id):
        if batch_df.isEmpty():
            return
        batch_df = batch_df.persist()   # used several times below -> compute once

        # --- history for the baseline: readings already stored in PostgreSQL
        #     from the last BASELINE_DAYS days before this batch, plus the batch
        #     itself (so it works even if one batch spans several days).
        # (formatted with its UTC offset so PostgreSQL gets the exact instant)
        start = batch_df.agg(F.date_format(F.min("event_time"), "yyyy-MM-dd HH:mm:ssXXX")).first()[0]
        history_sql = (f"(SELECT device_id, hour_of_day, event_time, power_kw FROM readings_clean "
                       f"WHERE event_time >= TIMESTAMPTZ '{start}' - INTERVAL '{BASELINE_DAYS} days') AS h")
        history = (batch_df.sparkSession.read.jdbc(JDBC_URL, history_sql, properties=JDBC_PROPS)
                   .unionByName(batch_df.select("device_id", "hour_of_day", "event_time", "power_kw")))

        # --- baseline = median power of the SAME device at the SAME hour of day on
        #     EARLIER days. Same hour, because an AC at 15:00 is normally far higher
        #     than at 03:00. Median, because one old spike should not move it.
        r, h = batch_df.alias("r"), history.alias("h")
        baseline = (r.join(h, (col("r.device_id") == col("h.device_id")) &
                              (col("r.hour_of_day") == col("h.hour_of_day")) &
                              (col("h.event_time") < col("r.event_time") - F.expr("INTERVAL 12 HOURS")) &
                              (col("h.event_time") >= col("r.event_time") - F.expr(f"INTERVAL {BASELINE_DAYS} DAYS")))
                    .groupBy(col("r.reading_id"))
                    .agg(F.percentile_approx(col("h.power_kw"), 0.5).alias("baseline_kw")))

        checked = batch_df.join(baseline, "reading_id", "left")   # no history yet -> baseline null

        # --- power spikes
        spikes = (checked
                  .where((col("baseline_kw").isNotNull()) &
                         (col("power_kw") > col("baseline_kw") * SPIKE_FACTOR) &
                         (col("power_kw") - col("baseline_kw") >= MIN_SPIKE_DELTA_KW))
                  .withColumn("alert_type", F.lit("power_spike"))
                  .withColumn("ratio", F.round(col("power_kw") / col("baseline_kw"), 2))
                  .withColumn("message", F.format_string("%s at %s used %.2f kW, %.1fx its usual %.2f kW",
                                                         col("device_name"), col("site_id"), col("power_kw"),
                                                         col("ratio"), col("baseline_kw"))))

        # --- voltage problems (thresholds depend on the site's supply voltage)
        lo = F.when(col("site_type") == "Factory", VOLT_FACTORY[0]).otherwise(VOLT_HOME[0])
        hi = F.when(col("site_type") == "Factory", VOLT_FACTORY[1]).otherwise(VOLT_HOME[1])
        voltage = (checked
                   .where(col("voltage_v").isNotNull() & ((col("voltage_v") < lo) | (col("voltage_v") > hi)))
                   .withColumn("alert_type", F.when(col("voltage_v") == 0, "voltage_outage")
                                               .when(col("voltage_v") < lo, "voltage_sag")
                                               .otherwise("voltage_surge"))
                   .withColumn("ratio", F.lit(None).cast("double"))
                   .withColumn("message", F.format_string("%s: %.1f V at %s (allowed %.0f-%.0f V)",
                                                          col("alert_type"), col("voltage_v"), col("site_id"), lo, hi)))

        alert_cols = ["reading_id", "alert_type", "event_time", "site_id", "device_id", "device_name",
                      "power_kw", "baseline_kw", "ratio", "voltage_v", "message"]
        alerts = spikes.select(alert_cols).unionByName(voltage.select(alert_cols)).persist()

        # --- 1) store every clean reading (DO NOTHING: a reading never changes)
        upsert(batch_df, "readings_clean", ["reading_id"], on_conflict="nothing")

        if not alerts.isEmpty():
            # --- 2) alerts -> PostgreSQL
            upsert(alerts, "spike_alerts", ["reading_id", "alert_type"], on_conflict="nothing")
            # --- 3) alerts -> Kafka topic energy-alerts (key = site_id)
            (alerts.select(col("site_id").alias("key"),
                           F.to_json(F.struct(*alert_cols)).alias("value"))
                   .write.format("kafka")
                   .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
                   .option("topic", TOPIC_ALERTS)
                   .save())
            show(alerts.select("event_time", "alert_type", "site_id", "device_name", "power_kw",
                               "baseline_kw", "ratio", "voltage_v").orderBy("event_time"),
                 f"[spikes] batch {batch_id}: {alerts.count()} ALERTS")
        print(f"[spikes] batch {batch_id}: {batch_df.count()} readings stored, "
              f"{checked.where(col('baseline_kw').isNull()).count()} without baseline yet (first day)")
        alerts.unpersist()
        batch_df.unpersist()

    # No aggregation here, so "append": every reading is handled exactly once.
    return readings.writeStream.outputMode("append").foreachBatch(write)


# =============================================================================
# Query 4 - renewable vs grid
# =============================================================================
def renewable_vs_grid(readings):
    hourly = (readings
              .groupBy(window(col("event_time"), "1 hour"), col("site_id"))
              .agg(F.round(F.sum("energy_kwh"), 4).alias("consumption_kwh"),
                   # every device row carries the SITE's solar output for that hour,
                   # so max() (not sum) gives the site's solar energy
                   F.round(F.max("solar_kwh"), 4).alias("solar_kwh"))
              .select(col("window.start").alias("window_start"),
                      col("window.end").alias("window_end"),
                      "site_id", "consumption_kwh", "solar_kwh",
                      F.round(col("consumption_kwh") - col("solar_kwh"), 4).alias("net_grid_kwh"),
                      # % of consumption covered by solar (max 100 %)
                      F.round(100 * F.least(col("solar_kwh"), col("consumption_kwh"))
                              / col("consumption_kwh"), 1).alias("renewable_pct")))

    def write(batch_df, batch_id):
        if batch_df.isEmpty():
            return
        upsert(batch_df, "renewable_summary", ["window_start", "site_id"])
        show(batch_df.where(col("solar_kwh") > 0).orderBy("window_start", "site_id"),
             f"[renewable] batch {batch_id}: hours with solar (net_grid < 0 = surplus to the grid)")

    return hourly.writeStream.outputMode("update").foreachBatch(write)


# =============================================================================
QUERIES = {"peak": peak_hours, "devices": device_breakdown,
           "spikes": spike_detection, "renewable": renewable_vs_grid}

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--query", choices=["all"] + list(QUERIES), default="all")
    args = parser.parse_args()

    spark = get_spark("EnergyAnalytics")
    readings = read_clean_stream(spark)          # one streaming DataFrame, shared

    names = list(QUERIES) if args.query == "all" else [args.query]
    for name in names:
        (QUERIES[name](readings)
         .queryName(name)
         .option("checkpointLocation", os.path.join(CHECKPOINT_DIR, name))  # progress + state
         .trigger(processingTime=TRIGGER)
         .start())
        print(f"started query '{name}'")

    # Block until any query fails or you press Ctrl+C.
    spark.streams.awaitAnyTermination()
