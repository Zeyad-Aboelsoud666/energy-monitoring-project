#!/usr/bin/env zsh
# =============================================================================
# run_producer.sh - STEP 1: publish meter readings to Kafka topic energy-raw.
#   ./scripts/run_producer.sh                     # replay the CSV, 1 hour of data per second
#   ./scripts/run_producer.sh --speed 600         # slower: 1 day in ~2.4 minutes
#   ./scripts/run_producer.sh --source sim        # simulated meters instead of the CSV
#   ./scripts/run_producer.sh --order file        # raw file order (watermark demo)
# Any option is passed straight to producer/kafka_producer.py (see --help).
# =============================================================================
source "${0:A:h}/env.sh"
cd "$PROJECT_DIR"
exec .venv/bin/python producer/kafka_producer.py --speed 3600 "$@"
