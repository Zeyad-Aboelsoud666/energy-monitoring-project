#!/usr/bin/env zsh
# =============================================================================
# stop_all.sh - stop NiFi, Kafka and PostgreSQL cleanly (reverse start order).
# Stop the producer and the Spark job first (Ctrl+C in their terminals).
# =============================================================================
source "${0:A:h}/env.sh"

echo ">> NiFi"
"$NIFI_HOME/bin/nifi.sh" stop >/dev/null 2>&1 && echo "   stopped"

echo ">> Kafka"
"$KAFKA_HOME/bin/kafka-server-stop.sh" >/dev/null 2>&1
# Wait until the port is released so a restart does not fail with "port in use".
while nc -z localhost 9092 2>/dev/null; do sleep 1; done
echo "   stopped"

echo ">> PostgreSQL"
if command -v brew >/dev/null 2>&1; then
  brew services stop postgresql@16 >/dev/null && echo "   stopped"
else
  sudo service postgresql stop && echo "   stopped"     # Linux / WSL
fi
