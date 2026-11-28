#!/usr/bin/env zsh
# =============================================================================
# check_nifi.sh - prove that NiFi did its job (steps 2-3):
#   * how many messages are in each topic (raw in, clean + rejected out)
#   * 3 sample messages from energy-clean   (transformed fields present?)
#   * 3 sample messages from energy-rejected (rejection_reason present?)
#   * rejection reasons counted
# Uses kafka-console-consumer.sh with its own throw-away consumer group, so it
# does not disturb NiFi's (nifi-etl) or Spark's offsets.
# =============================================================================
source "${0:A:h}/env.sh"
KB="$KAFKA_HOME/bin"

echo "=== Messages per topic (sum of partition end offsets) ==="
for t in $TOPIC_RAW $TOPIC_CLEAN $TOPIC_REJECTED $TOPIC_ALERTS; do
  n=$("$KB/kafka-get-offsets.sh" --bootstrap-server "$KAFKA_BOOTSTRAP" --topic "$t" 2>/dev/null \
      | awk -F: '{s+=$3} END {print s+0}')
  printf "  %-16s %6s\n" "$t" "$n"
done

echo "\n=== energy-clean: 3 sample messages (key = site_id) ==="
"$KB/kafka-console-consumer.sh" --bootstrap-server "$KAFKA_BOOTSTRAP" --topic "$TOPIC_CLEAN" \
    --from-beginning --max-messages 3 --formatter-property print.key=true 2>/dev/null

echo "\n=== energy-rejected: 3 sample messages ==="
"$KB/kafka-console-consumer.sh" --bootstrap-server "$KAFKA_BOOTSTRAP" --topic "$TOPIC_REJECTED" \
    --from-beginning --max-messages 3 2>/dev/null

echo "\n=== energy-rejected: count per rejection_reason ==="
"$KB/kafka-console-consumer.sh" --bootstrap-server "$KAFKA_BOOTSTRAP" --topic "$TOPIC_REJECTED" \
    --from-beginning --timeout-ms 5000 2>/dev/null \
  | grep -o '"rejection_reason":"[a-z_]*"' | sort | uniq -c | sort -rn

echo "\n=== NiFi consumer group nifi-etl: offsets and LAG (0 = NiFi is up to date) ==="
"$KB/kafka-consumer-groups.sh" --bootstrap-server "$KAFKA_BOOTSTRAP" --describe --group nifi-etl 2>/dev/null
