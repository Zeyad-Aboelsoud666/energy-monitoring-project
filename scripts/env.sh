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
# serves everything. Search order:
#   macOS: a registered JDK 21 (Temurin), then Homebrew openjdk@21
#          (/opt/homebrew = Apple Silicon, /usr/local = Intel Mac)
#   Linux / Windows WSL: apt's openjdk-21 in /usr/lib/jvm
# Each candidate is checked with `java -version`, because `java_home -v 21`
# can hand back a newer JDK (e.g. 25) when 21 is not registered with macOS.
_is_jdk21() { [[ -x "$1/bin/java" ]] && "$1/bin/java" -version 2>&1 | grep -q 'version "21'; }
if ! _is_jdk21 "$JAVA_HOME"; then
  for jdk in "$( [[ -x /usr/libexec/java_home ]] && /usr/libexec/java_home -v 21 2>/dev/null )" \
             /opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home \
             /usr/local/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home \
             /usr/lib/jvm/java-21-openjdk-*(N); do
    if _is_jdk21 "$jdk"; then export JAVA_HOME="$jdk"; break; fi
  done
fi
unfunction _is_jdk21
export PATH="$JAVA_HOME/bin:$PATH"

# --- Tool locations ----------------------------------------------------------
export KAFKA_HOME="${KAFKA_HOME:-$HOME/kafka}"
export NIFI_HOME="${NIFI_HOME:-$HOME/nifi}"
# postgresql@16 is "keg-only" in Homebrew, so psql is not on PATH by default.
# (On Linux/WSL apt puts psql in /usr/bin already; these folders just don't exist.)
export PATH="/opt/homebrew/opt/postgresql@16/bin:/usr/local/opt/postgresql@16/bin:$PATH"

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
# We connect as $USER over localhost.
#   macOS (Homebrew): that superuser exists with no password ("trust"), so the
#                     password below is simply ignored.
#   Linux / WSL (apt): the README setup creates role $USER with this password.
export PGHOST="localhost"
export PGPORT="5432"
export PGDATABASE="energy_db"
export PGUSER="${PGUSER:-$USER}"
export PGPASSWORD="${PGPASSWORD:-energy2026}"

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
