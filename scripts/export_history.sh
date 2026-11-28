#!/usr/bin/env zsh
# =============================================================================
# export_history.sh - dump the clean readings stored by Spark (readings_clean)
# to data/clean_history.csv, the input of the batch scripts in batch/.
# Times are written in Cairo local time, e.g. 2026-11-01 18:00:00+02.
# The notes column is left out so no field contains a comma (simple RDD parsing).
# =============================================================================
source "${0:A:h}/env.sh"
OUT="$PROJECT_DIR/data/clean_history.csv"
psql -q -d energy_db -c "\copy (
  SELECT reading_id, event_time, site_id, site_type, city, device_id, device_name,
         power_kw, energy_kwh, voltage_v, voltage_status, solar_kwh, net_grid_kw,
         hour_of_day, day_of_week, is_peak_hour
  FROM readings_clean ORDER BY event_time, reading_id
) TO '$OUT' WITH (FORMAT csv, HEADER true)"
echo "Exported $(($(wc -l < "$OUT") - 1)) readings to data/clean_history.csv"
