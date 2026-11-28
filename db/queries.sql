-- =============================================================================
-- queries.sql - the analysis queries we demo on the PostgreSQL results.
-- Run all:  psql -d energy_db -f db/queries.sql
-- (Times show in Cairo local time: the database time zone is Africa/Cairo.)
-- =============================================================================
\echo '=== 0. Row counts: every table was filled by Spark ==='
SELECT 'readings_clean' AS table_name, count(*) FROM readings_clean
UNION ALL SELECT 'hourly_consumption', count(*) FROM hourly_consumption
UNION ALL SELECT 'device_consumption', count(*) FROM device_consumption
UNION ALL SELECT 'spike_alerts',       count(*) FROM spike_alerts
UNION ALL SELECT 'renewable_summary',  count(*) FROM renewable_summary;

\echo '=== 1a. Peak hour of every site (over all days) ==='
SELECT site_id, site_type, hour_of_day AS peak_hour, round(kwh::numeric, 2) AS total_kwh
FROM (
    SELECT site_id, site_type, hour_of_day, sum(total_kwh) AS kwh,
           rank() OVER (PARTITION BY site_id ORDER BY sum(total_kwh) DESC) AS rnk
    FROM hourly_consumption
    GROUP BY site_id, site_type, hour_of_day
) t
WHERE rnk = 1
ORDER BY site_id;

\echo '=== 1b. Peak hour per site on the latest day (view v_peak_hours_today) ==='
SELECT * FROM v_peak_hours_today;

\echo '=== 1c. Load curve: average kWh per hour of day, all sites (view v_load_by_hour) ==='
SELECT * FROM v_load_by_hour;

\echo '=== 1d. Share of energy used in the evening peak window 18:00-22:00, per site type ==='
SELECT site_type,
       round((100 * sum(energy_kwh) FILTER (WHERE is_peak_hour) / sum(energy_kwh))::numeric, 1) AS pct_in_peak_hours
FROM readings_clean GROUP BY site_type ORDER BY 2 DESC;

\echo '=== 2a. Device ranking, all sites (view v_top_devices) ==='
SELECT * FROM v_top_devices;

\echo '=== 2b. Device breakdown per site (share of the site total) ==='
SELECT site_id, device_name,
       round(sum(energy_kwh)::numeric, 2) AS kwh,
       round(100 * sum(energy_kwh)::numeric / sum(sum(energy_kwh)::numeric) OVER (PARTITION BY site_id), 1) AS share_pct
FROM readings_clean
GROUP BY site_id, device_name
ORDER BY site_id, kwh DESC;

\echo '=== 2c. Streaming sliding windows: biggest device share in one 3-hour window ==='
SELECT to_char(window_start, 'MM-DD HH24:MI') AS from_local, to_char(window_end, 'HH24:MI') AS to_local,
       site_id, device_name, round(device_kwh::numeric, 2) AS device_kwh, share_pct
FROM device_consumption
ORDER BY share_pct DESC, device_kwh DESC
LIMIT 10;

\echo '=== 3a. Spikes and voltage alerts per day ==='
SELECT (event_time AT TIME ZONE 'Africa/Cairo')::date AS day,
       count(*) FILTER (WHERE alert_type = 'power_spike')     AS power_spikes,
       count(*) FILTER (WHERE alert_type LIKE 'voltage_%')     AS voltage_alerts
FROM spike_alerts GROUP BY 1 ORDER BY 1;

\echo '=== 3b. Biggest spikes (ratio = power / usual power of that device at that hour) ==='
SELECT to_char(event_time, 'YYYY-MM-DD HH24:MI') AS time_local, site_id, device_name,
       round(power_kw::numeric, 3) AS power_kw, round(baseline_kw::numeric, 3) AS usual_kw, ratio
FROM spike_alerts WHERE alert_type = 'power_spike'
ORDER BY ratio DESC LIMIT 10;

\echo '=== 3c. Most recent alerts (view v_recent_alerts) ==='
SELECT event_time_local, alert_type, site_id, device_name, power_kw, baseline_kw, ratio FROM v_recent_alerts LIMIT 15;

\echo '=== 4a. Renewable share per site (view v_renewable_share) ==='
SELECT * FROM v_renewable_share;

\echo '=== 4b. Hours in which a site produced MORE solar than it used (surplus to the grid) ==='
SELECT site_id, count(*) AS surplus_hours, round(-sum(net_grid_kwh)::numeric, 2) AS surplus_kwh
FROM renewable_summary WHERE net_grid_kwh < 0
GROUP BY site_id ORDER BY surplus_kwh DESC;
