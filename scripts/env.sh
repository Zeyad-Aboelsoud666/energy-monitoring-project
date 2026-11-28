#!/usr/bin/env zsh
# =============================================================================
# env.sh - shared settings for every other script.
# Every script does `source scripts/env.sh` first, so paths, versions and
# passwords are defined in ONE place. Change them here, not in each script.
# =============================================================================

# --- Project root (the folder that contains scripts/, producer/, ...) -------
# ${0:A:h} is zsh for "absolute folder of this file"; we go one level up.
export PROJECT_DIR="${PROJECT_DIR:-${0:A:h:h}}"

# --- Java 21 -----------------------------------------------------------------
# NiFi 2.x needs Java 21; Spark 4.2 and Kafka 4.3 also run on 21, so one JDK
# serves everything. We first ask macOS for a registered JDK 21 (Temurin cask),
# then fall back to Homebrew's openjdk@21 formula (installed without sudo).
if [[ -z "$JAVA_HOME" ]] || ! "$JAVA_HOME/bin/java" -version 2>&1 | grep -q '"21'; then
  if /usr/libexec/java_home -v 21 >/dev/null 2>&1; then
    export JAVA_HOME="$(/usr/libexec/java_home -v 21)"
  elif [[ -d /opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home ]]; then
    export JAVA_HOME=/opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home
  fi
fi
export PATH="$JAVA_HOME/bin:$PATH"

# --- Tool locations ----------------------------------------------------------
export KAFKA_HOME="${KAFKA_HOME:-$HOME/kafka}"
export NIFI_HOME="${NIFI_HOME:-$HOME/nifi}"
# postgresql@16 is "keg-only" in Homebrew, so psql is not on PATH by default.
export PATH="/opt/homebrew/opt/postgresql@16/bin:$PATH"

# --- Kafka -------------------------------------------------------------------
export KAFKA_BOOTSTRAP="localhost:9092"
export TOPIC_RAW="energy-raw"
export TOPIC_CLEAN="energy-clean"
export TOPIC_REJECTED="energy-rejected"
export TOPIC_ALERTS="energy-alerts"

# --- NiFi (local single-user login; change if you like, min 12 characters) ---
export NIFI_URL="https://localhost:8443"
export NIFI_USER="admin"
export NIFI_PASSWORD="energyNifi2026"

# --- PostgreSQL --------------------------------------------------------------
# Homebrew Postgres creates a superuser named after your macOS account with no
# password, so we connect as $USER over localhost.
export PGHOST="localhost"
export PGPORT="5432"
export PGDATABASE="energy_db"
export PGUSER="${PGUSER:-$USER}"

# --- Spark -------------------------------------------------------------------
# Scala 2.13 builds, matching PySpark 4.2.1 and Kafka 4.3.2 (course versions).
export SPARK_PACKAGES="org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1,org.apache.kafka:kafka-clients:4.3.2,org.postgresql:postgresql:42.7.15"
# SPARK_HOME = the Spark that pip installed inside .venv (pyspark package).
# Setting it explicitly also avoids a bug in pyspark's find-spark-home script
# when the project path contains spaces.
if [[ -x "$PROJECT_DIR/.venv/bin/python" ]]; then
  export SPARK_HOME="$("$PROJECT_DIR/.venv/bin/python" -c 'import pyspark, os; print(os.path.dirname(pyspark.__file__))')"
fi
export PYSPARK_PYTHON="$PROJECT_DIR/.venv/bin/python"
export PYSPARK_DRIVER_PYTHON="$PROJECT_DIR/.venv/bin/python"
