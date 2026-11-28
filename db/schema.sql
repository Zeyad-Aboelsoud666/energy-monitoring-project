-- =============================================================================
-- schema.sql - STEP 6: PostgreSQL tables, indexes and views for energy_db.
-- Run:  psql -d energy_db -f db/schema.sql     (start_all.sh does this for you)
-- Safe to run again: everything uses IF NOT EXISTS / CREATE OR REPLACE.
--
-- Times are stored as TIMESTAMPTZ (an exact instant). The database's display
-- time zone is set to Africa/Cairo so psql shows local Egyptian time.
-- =============================================================================
ALTER DATABASE energy_db SET timezone TO 'Africa/Cairo';
SET timezone TO 'Africa/Cairo';

-- -----------------------------------------------------------------------------
-- 1. readings_clean: every clean reading Spark received (one row per reading)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS readings_clean (
    reading_id      TEXT PRIMARY KEY,
    event_time      TIMESTAMPTZ NOT NULL,
    site_id         TEXT NOT NULL,
    site_type       TEXT,
    city            TEXT,
    meter_id        TEXT,
    device_id       TEXT NOT NULL,
    device_name     TEXT NOT NULL,
    power_kw        DOUBLE PRECISION,
    energy_kwh      DOUBLE PRECISION,
    voltage_v       DOUBLE PRECISION,
    voltage_status  TEXT,
    solar_kwh       DOUBLE PRECISION,
    net_grid_kw     DOUBLE PRECISION,
    outdoor_temp_c  DOUBLE PRECISION,
    status          TEXT,
    notes           TEXT,
    hour_of_day     INT,
    day_of_week     TEXT,
    is_peak_hour    BOOLEAN,
    etl_processed_at TIMESTAMPTZ,
    loaded_at       TIMESTAMPTZ DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_readings_time   ON readings_clean (event_time);
CREATE INDEX IF NOT EXISTS idx_readings_site   ON readings_clean (site_id, event_time);
CREATE INDEX IF NOT EXISTS idx_readings_device ON readings_clean (device_id, hour_of_day);

-- -----------------------------------------------------------------------------
-- 2. hourly_consumption: query 1 (peak hours) - one row per site per hour
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS hourly_consumption (
    window_start    TIMESTAMPTZ NOT NULL,
    window_end      TIMESTAMPTZ NOT NULL,
    site_id         TEXT NOT NULL,
    site_type       TEXT,
    total_kwh       DOUBLE PRECISION,
    avg_kw          DOUBLE PRECISION,
    max_kw          DOUBLE PRECISION,
    readings        BIGINT,
    hour_of_day     INT,
    updated_at      TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (window_start, site_id)
);
CREATE INDEX IF NOT EXISTS idx_hourly_site ON hourly_consumption (site_id, window_start);

-- -----------------------------------------------------------------------------
-- 3. device_consumption: query 2 (device breakdown) - sliding windows
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS device_consumption (
    window_start    TIMESTAMPTZ NOT NULL,
    window_end      TIMESTAMPTZ NOT NULL,
    site_id         TEXT NOT NULL,
    device_name     TEXT NOT NULL,
    device_kwh      DOUBLE PRECISION,
    avg_kw          DOUBLE PRECISION,
    readings        BIGINT,
    site_kwh        DOUBLE PRECISION,
    share_pct       DOUBLE PRECISION,
    updated_at      TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (window_start, window_end, site_id, device_name)
);
CREATE INDEX IF NOT EXISTS idx_device_site ON device_consumption (site_id, window_start);

-- -----------------------------------------------------------------------------
-- 4. spike_alerts: query 3 (spike + voltage alerts) - one row per alert
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS spike_alerts (
    reading_id      TEXT NOT NULL,
    alert_type      TEXT NOT NULL,          -- power_spike | voltage_sag | voltage_surge | voltage_outage
    event_time      TIMESTAMPTZ NOT NULL,
    site_id         TEXT NOT NULL,
    device_id       TEXT,
    device_name     TEXT,
    power_kw        DOUBLE PRECISION,
    baseline_kw     DOUBLE PRECISION,
    ratio           DOUBLE PRECISION,
    voltage_v       DOUBLE PRECISION,
    message         TEXT,
    detected_at     TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (reading_id, alert_type)
);
CREATE INDEX IF NOT EXISTS idx_alerts_time ON spike_alerts (event_time);
CREATE INDEX IF NOT EXISTS idx_alerts_site ON spike_alerts (site_id, event_time);

-- -----------------------------------------------------------------------------
-- 5. renewable_summary: query 4 (solar vs grid) - one row per site per hour
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS renewable_summary (
    window_start      TIMESTAMPTZ NOT NULL,
    window_end        TIMESTAMPTZ NOT NULL,
    site_id           TEXT NOT NULL,
    consumption_kwh   DOUBLE PRECISION,
    solar_kwh         DOUBLE PRECISION,
    net_grid_kwh      DOUBLE PRECISION,
    renewable_pct     DOUBLE PRECISION,
    updated_at        TIMESTAMPTZ DEFAULT now(),
    PRIMARY KEY (window_start, site_id)
);
CREATE INDEX IF NOT EXISTS idx_renew_site ON renewable_summary (site_id, window_start);

-- -----------------------------------------------------------------------------
-- Staging tables. Spark appends each micro-batch here with df.write.jdbc(),
-- then one SQL statement merges it into the real table with
-- INSERT ... ON CONFLICT DO UPDATE (an "upsert"). LIKE copies the columns but
-- NOT the primary key, so the staging table accepts anything Spark sends.
-- UNLOGGED = faster, not crash-safe (fine: it is emptied every batch).
-- -----------------------------------------------------------------------------
CREATE UNLOGGED TABLE IF NOT EXISTS stg_readings_clean     (LIKE readings_clean     INCLUDING DEFAULTS);
CREATE UNLOGGED TABLE IF NOT EXISTS stg_hourly_consumption (LIKE hourly_consumption INCLUDING DEFAULTS);
CREATE UNLOGGED TABLE IF NOT EXISTS stg_device_consumption (LIKE device_consumption INCLUDING DEFAULTS);
CREATE UNLOGGED TABLE IF NOT EXISTS stg_spike_alerts       (LIKE spike_alerts       INCLUDING DEFAULTS);
CREATE UNLOGGED TABLE IF NOT EXISTS stg_renewable_summary  (LIKE renewable_summary  INCLUDING DEFAULTS);

-- =============================================================================
-- Views for the report / demo
-- =============================================================================

-- Peak hour of every site for the most recent day in the data
-- ("today" = latest event date, because we replay November 2026 data).
CREATE OR REPLACE VIEW v_peak_hours_today AS
WITH latest AS (
    SELECT max((window_start AT TIME ZONE 'Africa/Cairo')::date) AS day FROM hourly_consumption
), ranked AS (
    SELECT h.*,
           RANK() OVER (PARTITION BY h.site_id ORDER BY h.total_kwh DESC) AS rnk
    FROM hourly_consumption h, latest
    WHERE (h.window_start AT TIME ZONE 'Africa/Cairo')::date = latest.day
)
SELECT site_id, site_type,
       to_char(window_start AT TIME ZONE 'Africa/Cairo', 'YYYY-MM-DD HH24:00') AS peak_hour_local,
       round(total_kwh::numeric, 3) AS total_kwh,
       round(avg_kw::numeric, 3)    AS avg_kw
FROM ranked WHERE rnk = 1
ORDER BY total_kwh DESC;

-- Average load per local hour of day (all days): shows the daily load curve
CREATE OR REPLACE VIEW v_load_by_hour AS
SELECT hour_of_day,
       round(sum(total_kwh)::numeric / count(DISTINCT (window_start AT TIME ZONE 'Africa/Cairo')::date), 3) AS avg_kwh_all_sites,
       round(avg(avg_kw)::numeric, 3) AS avg_kw_per_site
FROM hourly_consumption
GROUP BY hour_of_day
ORDER BY hour_of_day;

-- Devices ranked by total energy (from the clean readings)
CREATE OR REPLACE VIEW v_top_devices AS
SELECT device_name,
       count(DISTINCT device_id)           AS devices,
       round(sum(energy_kwh)::numeric, 2)  AS total_kwh,
       round(avg(power_kw)::numeric, 3)    AS avg_kw,
       round(100 * sum(energy_kwh)::numeric / sum(sum(energy_kwh)::numeric) OVER (), 1) AS share_pct
FROM readings_clean
GROUP BY device_name
ORDER BY total_kwh DESC;

-- The 50 most recent alerts, in local time
CREATE OR REPLACE VIEW v_recent_alerts AS
SELECT to_char(event_time AT TIME ZONE 'Africa/Cairo', 'YYYY-MM-DD HH24:MI') AS event_time_local,
       alert_type, site_id, device_name,
       round(power_kw::numeric, 3) AS power_kw,
       round(baseline_kw::numeric, 3) AS baseline_kw,
       round(ratio::numeric, 2) AS ratio,
       voltage_v, message
FROM spike_alerts
ORDER BY event_time DESC
LIMIT 50;

-- Solar coverage per site (all hours)
CREATE OR REPLACE VIEW v_renewable_share AS
SELECT site_id,
       round(sum(consumption_kwh)::numeric, 2) AS consumption_kwh,
       round(sum(solar_kwh)::numeric, 2)       AS solar_kwh,
       round(sum(net_grid_kwh)::numeric, 2)    AS net_grid_kwh,
       round(100 * least(sum(solar_kwh), sum(consumption_kwh))::numeric
             / nullif(sum(consumption_kwh), 0)::numeric, 1) AS renewable_pct
FROM renewable_summary
GROUP BY site_id
ORDER BY renewable_pct DESC NULLS LAST;
