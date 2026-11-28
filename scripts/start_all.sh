#!/usr/bin/env zsh
# =============================================================================
# start_all.sh - start PostgreSQL, Kafka (KRaft) and NiFi, in that order.
# Safe to run twice: each service is only started if it is not already up.
# Usage:  ./scripts/start_all.sh
# =============================================================================
source "${0:A:h}/env.sh"
mkdir -p "$PROJECT_DIR/logs"

# --- 1. PostgreSQL -------------------------------------------------------------
# macOS: Homebrew background service.  Linux / WSL: the apt "postgresql" service
# (asks for your sudo password once).
echo ">> PostgreSQL"
if ! pg_isready -h localhost -q; then
  if command -v brew >/dev/null 2>&1; then
    brew services start postgresql@16 >/dev/null
  else
    sudo service postgresql start
  fi
fi
until pg_isready -h localhost -q; do sleep 1; done
# Create the database + tables the first time (schema.sql is idempotent).
if ! psql -d postgres -tAc "SELECT 1 FROM pg_database WHERE datname='energy_db'" | grep -q 1; then
  createdb energy_db
fi
PGOPTIONS="-c client_min_messages=warning" psql -q -d energy_db -f "$PROJECT_DIR/db/schema.sql"
echo "   PostgreSQL ready (database energy_db)"

# --- 2. Kafka in KRaft mode (no ZooKeeper) -----------------------------------
echo ">> Kafka"
if nc -z localhost 9092 2>/dev/null; then
  echo "   already running on 9092"
else
  # The storage directory must be "formatted" once with a cluster id.
  # log.dirs in config/server.properties defaults to /tmp/kraft-combined-logs.
  LOG_DIR=$(grep '^log.dirs=' "$KAFKA_HOME/config/server.properties" | cut -d= -f2)
  if [[ ! -f "$LOG_DIR/meta.properties" ]]; then
    KAFKA_CLUSTER_ID=$("$KAFKA_HOME/bin/kafka-storage.sh" random-uuid)
    "$KAFKA_HOME/bin/kafka-storage.sh" format --standalone -t "$KAFKA_CLUSTER_ID" \
        -c "$KAFKA_HOME/config/server.properties"
  fi
  # -daemon runs the broker in the background; its log goes to ~/kafka/logs.
  "$KAFKA_HOME/bin/kafka-server-start.sh" -daemon "$KAFKA_HOME/config/server.properties"
  until nc -z localhost 9092 2>/dev/null; do sleep 1; done
  echo "   Kafka broker up on localhost:9092"
fi

# --- 3. NiFi -----------------------------------------------------------------
echo ">> NiFi"
if curl -sk -o /dev/null "$NIFI_URL/nifi/"; then
  echo "   already running"
else
  # Set a known login once, instead of hunting for the random one in the log.
  if ! grep -q "$NIFI_USER" "$NIFI_HOME/conf/login-identity-providers.xml" 2>/dev/null; then
    "$NIFI_HOME/bin/nifi.sh" set-single-user-credentials "$NIFI_USER" "$NIFI_PASSWORD" >/dev/null
  fi
  "$NIFI_HOME/bin/nifi.sh" start >/dev/null 2>&1   # detach fully from this terminal
  echo -n "   waiting for NiFi UI (first start takes 1-2 min)"
  until curl -sk -o /dev/null "$NIFI_URL/nifi/"; do echo -n "."; sleep 5; done
  echo
fi
echo "   NiFi UI: $NIFI_URL/nifi   login: $NIFI_USER / $NIFI_PASSWORD"
echo "All services started."
