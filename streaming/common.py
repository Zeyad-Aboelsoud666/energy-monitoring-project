"""
common.py - shared pieces for the Spark Structured Streaming job (STEPS 4-6).

  get_spark()          the SparkSession (with the Kafka + PostgreSQL packages)
  CLEAN_SCHEMA         the schema of one message in topic energy-clean
  read_clean_stream()  readStream from Kafka energy-clean -> typed DataFrame
  upsert()             write a micro-batch to PostgreSQL without duplicates
"""
import os

import psycopg2
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp
from pyspark.sql.types import (BooleanType, DoubleType, IntegerType, StringType,
                               StructType)

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CHECKPOINT_DIR = os.path.join(PROJECT_DIR, "checkpoints")

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC_CLEAN = os.environ.get("TOPIC_CLEAN", "energy-clean")
TOPIC_ALERTS = os.environ.get("TOPIC_ALERTS", "energy-alerts")

# Maven packages Spark downloads on first start (cached in ~/.ivy2 afterwards):
#   spark-sql-kafka  -> the "kafka" source/sink for Structured Streaming
#   kafka-clients    -> the Kafka client library it uses (course version 4.3.2)
#   postgresql       -> the JDBC driver for df.write.jdbc(...)
# Without them you get: "Failed to find data source: kafka".
PACKAGES = os.environ.get(
    "SPARK_PACKAGES",
    "org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1,"
    "org.apache.kafka:kafka-clients:4.3.2,"
    "org.postgresql:postgresql:42.7.15")

# PostgreSQL connection, values come from scripts/env.sh
# (macOS Homebrew: your user, password ignored; Linux/WSL: role $USER + PGPASSWORD)
PG = {
    "host": os.environ.get("PGHOST", "localhost"),
    "port": os.environ.get("PGPORT", "5432"),
    "dbname": os.environ.get("PGDATABASE", "energy_db"),
    "user": os.environ.get("PGUSER", os.environ.get("USER")),
    "password": os.environ.get("PGPASSWORD", ""),
}
JDBC_URL = f"jdbc:postgresql://{PG['host']}:{PG['port']}/{PG['dbname']}"
JDBC_PROPS = {"user": PG["user"], "password": PG["password"], "driver": "org.postgresql.Driver"}


def get_spark(app_name):
    spark = (SparkSession.builder
             .appName(app_name)
             .master("local[*]")                         # use all cores of the laptop
             .config("spark.jars.packages", PACKAGES)
             # Show and group times in Egyptian local time (peak hours are local).
             .config("spark.sql.session.timeZone", "Africa/Cairo")
             # Default is 200 shuffle partitions - far too many for a laptop and
             # a few thousand rows; 4 keeps every micro-batch fast.
             .config("spark.sql.shuffle.partitions", "4")
             # Avoid hostname problems on Macs (VPN, changing Wi-Fi names).
             .config("spark.driver.host", "localhost")
             .config("spark.driver.bindAddress", "127.0.0.1")
             .getOrCreate())
    spark.sparkContext.setLogLevel('WARN')
    return spark


# Schema of one clean reading (must match nifi/schemas/clean_reading.avsc).
# event_time arrives as an ISO-8601 string and is converted to a timestamp below.
CLEAN_SCHEMA = (StructType()
    .add("reading_id", StringType())
    .add("event_time", StringType())
    .add("site_id", StringType())
    .add("site_type", StringType())
    .add("city", StringType())
    .add("meter_id", StringType())
    .add("device_id", StringType())
    .add("device_name", StringType())
    .add("power_kw", DoubleType())
    .add("energy_kwh", DoubleType())
    .add("voltage_v", DoubleType())
    .add("voltage_status", StringType())
    .add("solar_kwh", DoubleType())
    .add("net_grid_kw", DoubleType())
    .add("outdoor_temp_c", DoubleType())
    .add("status", StringType())
    .add("notes", StringType())
    .add("hour_of_day", IntegerType())
    .add("day_of_week", StringType())
    .add("is_peak_hour", BooleanType())
    .add("etl_processed_at", StringType()))


def read_clean_stream(spark):
    """STEP 4: consume topic energy-clean in real time and parse the JSON."""
    raw = (spark.readStream
           .format("kafka")
           .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
           .option("subscribe", TOPIC_CLEAN)
           .option("startingOffsets", "earliest")   # first run: read from the beginning
           .option("failOnDataLoss", "false")       # topics are recreated by reset_pipeline.sh
           .load())

    # Kafka gives binary key/value columns. value -> string -> JSON -> columns.
    readings = (raw
                .select(from_json(col("value").cast("string"), CLEAN_SCHEMA).alias("r"))
                .select("r.*")
                .withColumn("event_time", to_timestamp(col("event_time")))
                .withColumn("etl_processed_at", to_timestamp(col("etl_processed_at"))))

    # Watermark: Spark keeps window state until it has seen event times
    # 10 minutes past the end of the window; data later than that is dropped
    # and the old state is freed (otherwise state grows forever).
    return readings.withWatermark("event_time", "10 minutes")


# -----------------------------------------------------------------------------
# PostgreSQL helpers
# -----------------------------------------------------------------------------
def run_sql(sql, params=None):
    """Run one SQL statement with psycopg2 (used for TRUNCATE / upsert)."""
    with psycopg2.connect(**PG) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)


def upsert(batch_df, table, keys, on_conflict="update"):
    """Write a micro-batch into `table` so that re-sent rows never duplicate.

    1. empty the staging table stg_<table>
    2. Spark appends the batch to it:   df.write.jdbc(..., mode="append")
    3. one SQL statement merges staging -> real table:
         INSERT ... ON CONFLICT (primary key) DO UPDATE / DO NOTHING
    Why: in "update" output mode Spark re-sends a window every time it
    changes; a plain append would store the same window many times.
    It also makes a re-run batch (after a crash) harmless.
    """
    staging = "stg_" + table
    cols = batch_df.columns
    col_list = ", ".join(cols)
    key_list = ", ".join(keys)

    run_sql(f"TRUNCATE {staging}")
    batch_df.write.jdbc(JDBC_URL, staging, mode="append", properties=JDBC_PROPS)

    if on_conflict == "update":
        updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in cols if c not in keys)
        action = f"DO UPDATE SET {updates}, updated_at = now()"
    else:
        action = "DO NOTHING"
    # DISTINCT ON keeps one row per key in case the batch itself contains a key twice.
    run_sql(f"""
        INSERT INTO {table} ({col_list})
        SELECT DISTINCT ON ({key_list}) {col_list} FROM {staging} ORDER BY {key_list}
        ON CONFLICT ({key_list}) {action}""")
