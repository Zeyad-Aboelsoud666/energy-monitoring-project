#!/usr/bin/env zsh
# =============================================================================
# run_batch.sh - the batch part of the project, in one command:
#   1. export the clean readings from PostgreSQL to data/clean_history.csv
#   2. RDD analysis            (batch/rdd_analysis.py)
#   3. DataFrame + SQL analysis (batch/dataframe_sql_analysis.py)
#   4. charts -> output/charts/*.png (batch/report_charts.py)
# env.sh sets SPARK_HOME / PYSPARK_PYTHON to the .venv, which spark-submit needs.
# Usage:  ./scripts/run_batch.sh
# =============================================================================
set -e
source "${0:A:h}/env.sh"
cd "$PROJECT_DIR"

./scripts/export_history.sh
.venv/bin/spark-submit batch/rdd_analysis.py
.venv/bin/spark-submit batch/dataframe_sql_analysis.py
.venv/bin/python batch/report_charts.py
echo "Batch done. Charts are in output/charts/"
