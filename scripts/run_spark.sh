#!/usr/bin/env zsh
# =============================================================================
# run_spark.sh - STEPS 4-6: start the Spark Structured Streaming job.
#   ./scripts/run_spark.sh                  # all 4 queries
#   ./scripts/run_spark.sh --query spikes   # only one (peak|devices|spikes|renewable)
# --packages downloads the Kafka connector and the PostgreSQL JDBC driver from
# Maven Central the first time (needs internet once, then cached in ~/.ivy2).
# Stop with Ctrl+C. Progress is kept in checkpoints/, so a restart continues
# where it stopped (delete checkpoints/ to start over: scripts/reset_pipeline.sh).
# =============================================================================
source "${0:A:h}/env.sh"
cd "$PROJECT_DIR"
exec .venv/bin/spark-submit \
  --master "local[*]" \
  --packages "$SPARK_PACKAGES" \
  --conf spark.sql.session.timeZone=Africa/Cairo \
  streaming/energy_analytics.py "$@"
