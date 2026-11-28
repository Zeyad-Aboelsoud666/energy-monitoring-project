#!/usr/bin/env zsh
# =============================================================================
# create_topics.sh - create the 4 Kafka topics used by the pipeline.
#
#   energy-raw       3 partitions  producer output (dirty, raw)
#   energy-clean     3 partitions  NiFi output (validated, transformed)
#   energy-rejected  1 partition   records NiFi rejected, with rejection_reason
#   energy-alerts    1 partition   spike / voltage alerts written by Spark
#
# Why 3 partitions? A partition is the unit of parallelism: up to 3 consumers in
# the same consumer group (NiFi threads, Spark tasks) can read energy-raw /
# energy-clean at the same time. Messages are keyed by site_id, so all readings
# of one site go to the same partition and stay in order.
# Why 1 partition for rejected/alerts? Low volume, and one partition keeps a
# single global order, which is easier to read in a demo.
# replication-factor 1: we have a single broker on a laptop.
# =============================================================================
source "${0:A:h}/env.sh"
KT="$KAFKA_HOME/bin/kafka-topics.sh"

create() {   # $1 = topic name, $2 = number of partitions
  "$KT" --bootstrap-server "$KAFKA_BOOTSTRAP" --create --if-not-exists \
        --topic "$1" --partitions "$2" --replication-factor 1
}

create "$TOPIC_RAW"      3
create "$TOPIC_CLEAN"    3
create "$TOPIC_REJECTED" 1
create "$TOPIC_ALERTS"   1

echo
echo "Topics now on the broker:"
"$KT" --bootstrap-server "$KAFKA_BOOTSTRAP" --describe --topic 'energy-.*' | grep -E '^Topic:'
