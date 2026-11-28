#!/usr/bin/env zsh
# =============================================================================
# demo.sh - prints the demo run-book: which terminal runs what, in which order.
# It does not start anything itself (except when you pass --setup, which runs
# the one-off steps 0-2 for you). Read it top to bottom during the presentation.
# =============================================================================
source "${0:A:h}/env.sh"
cd "$PROJECT_DIR"

if [[ "$1" == "--setup" ]]; then
  ./scripts/start_all.sh && ./scripts/create_topics.sh && \
  .venv/bin/python nifi/nifi_flow.py deploy && ./scripts/reset_pipeline.sh
  exit $?
fi

cat <<EOF

 REAL-TIME ENERGY MONITORING - DEMO RUN-BOOK      (project: $PROJECT_DIR)
 ================================================================================
 Open 4 terminal tabs, all in the project folder.

 TERMINAL 1 - infrastructure (once)
   ./scripts/start_all.sh                 # PostgreSQL, Kafka (KRaft), NiFi
   ./scripts/create_topics.sh             # energy-raw/clean/rejected/alerts
   .venv/bin/python nifi/nifi_flow.py deploy   # import + start the NiFi flow
   ./scripts/reset_pipeline.sh            # optional: start from empty topics/tables
   -> Browser: $NIFI_URL/nifi   login $NIFI_USER / $NIFI_PASSWORD

 TERMINAL 2 - Spark Structured Streaming (steps 4-6), start BEFORE the producer
   ./scripts/run_spark.sh
   -> wait for "started query 'renewable'"

 TERMINAL 3 - watch the alerts topic live
   $KAFKA_HOME/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \\
       --topic energy-alerts --formatter-property print.key=true

 TERMINAL 4 - the data source (step 1)
   ./scripts/run_producer.sh              # ~2.7 min for the 6 days of the CSV
   -> show NiFi canvas counters moving, Spark console batches, alerts in T3

 AFTER THE PRODUCER FINISHES (terminal 4)
   ./scripts/check_nifi.sh                # clean vs rejected, rejection reasons
   psql -d energy_db -f db/queries.sql    # the analysis queries
   ./scripts/run_batch.sh                 # export + RDD + DataFrame/SQL + PNGs in output/charts/

 STOP
   Ctrl+C in terminals 2, 3 (and 4 if still running), then ./scripts/stop_all.sh
EOF
