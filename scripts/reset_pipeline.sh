#!/usr/bin/env zsh
# =============================================================================
# reset_pipeline.sh - start the demo from zero (keeps the services running).
#   1. stop the NiFi flow, empty its queues, clear its duplicate cache
#   2. delete + recreate the 4 Kafka topics (all messages and offsets gone)
#   3. delete the Spark checkpoints (Spark forgets what it already read)
#   4. empty the PostgreSQL tables
# Stop the producer and the Spark job (Ctrl+C) before running this.
# =============================================================================
source "${0:A:h}/env.sh"
cd "$PROJECT_DIR"

echo ">> NiFi: stop flow, empty queues, clear dedup cache"
.venv/bin/python nifi/nifi_flow.py reset || echo "   (NiFi flow not deployed yet - skipped)"

echo ">> Kafka: delete topics and consumer group nifi-etl"
for t in $TOPIC_RAW $TOPIC_CLEAN $TOPIC_REJECTED $TOPIC_ALERTS; do
  "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server "$KAFKA_BOOTSTRAP" --delete --if-exists --topic "$t"
done
"$KAFKA_HOME/bin/kafka-consumer-groups.sh" --bootstrap-server "$KAFKA_BOOTSTRAP" \
    --delete --group nifi-etl >/dev/null 2>&1
sleep 3     # topic deletion is asynchronous
"${0:A:h}/create_topics.sh"

echo ">> Spark: delete checkpoints"
rm -rf "$PROJECT_DIR/checkpoints"

echo ">> PostgreSQL: empty tables"
psql -q -d energy_db -c "TRUNCATE readings_clean, hourly_consumption, device_consumption, spike_alerts, renewable_summary;"

echo ">> NiFi: start flow again"
.venv/bin/python nifi/nifi_flow.py start || true
echo "Reset done."
