-- QueryRecord "Transform & enrich" (relationship: clean)
-- Inner query  t : convert text -> numbers, W -> kW, Wh -> kWh, fix voltage.
-- Outer query    : canonical names, derived fields, rounding.
SELECT
  reading_id,
  "timestamp"                                   AS event_time,      -- already ISO-8601 UTC
  site_id,
  TRIM(CASE WHEN site_type IN ('home','residential')     THEN 'Home'
       WHEN site_type IN ('building','commercial')  THEN 'Building'
       ELSE 'Factory' END)                       AS site_type,
  TRIM(CASE city WHEN 'cairo' THEN 'Cairo'      WHEN 'giza'     THEN 'Giza'
            WHEN 'alex'  THEN 'Alexandria' WHEN 'alexandria' THEN 'Alexandria'
            WHEN 'tanta' THEN 'Tanta'      WHEN 'mansoura' THEN 'Mansoura'
            WHEN 'portsaid' THEN 'Port Said' ELSE city END) AS city,
  meter_id,
  device_id,
  device_canonical                              AS device_name,
  ROUND(power_kw, 4)                            AS power_kw,
  -- trust the meter's energy counter only if it agrees with power x 1 hour
  ROUND(CASE WHEN energy_raw_kwh IS NULL
               OR energy_raw_kwh > power_kw * 2 + 0.01
               OR energy_raw_kwh < power_kw * 0.5 - 0.01
             THEN power_kw ELSE energy_raw_kwh END, 4) AS energy_kwh,
  ROUND(voltage, 1)                             AS voltage_v,
  TRIM(CASE WHEN voltage IS NULL THEN 'unknown'
       WHEN voltage = 0     THEN 'outage'
       WHEN voltage < (CASE WHEN site_type IN ('factory','industrial') THEN 342.0 ELSE 207.0 END) THEN 'sag'
       WHEN voltage > (CASE WHEN site_type IN ('factory','industrial') THEN 418.0 ELSE 253.0 END) THEN 'surge'
       ELSE 'normal' END)                        AS voltage_status,
  ROUND(solar_kwh, 3)                           AS solar_kwh,
  -- each site has 3 metered devices: give each device an equal share of the site's solar
  ROUND(power_kw - solar_kwh / 3.0, 4)          AS net_grid_kw,
  outdoor_temp                                  AS outdoor_temp_c,
  TRIM(CASE WHEN status IN ('WARN','WARNING')  THEN 'WARN'
       WHEN status IN ('ERROR','FAULT')   THEN 'FAULT'
       ELSE 'OK' END)                            AS status,
  TRIM(CASE WHEN TRIM(notes) = '' THEN NULL ELSE TRIM(notes) END) AS notes,
  CAST(hour_of_day AS INTEGER)                  AS hour_of_day,
  day_of_week,
  CAST(hour_of_day AS INTEGER) BETWEEN 18 AND 21 AS is_peak_hour,   -- 18:00-22:00 local
  etl_processed_at
FROM (
  SELECT *,
    CASE WHEN power_unit = 'kw' THEN CAST(power_value AS DOUBLE)
         ELSE CAST(power_value AS DOUBLE) / 1000.0 END                AS power_kw,
    CASE WHEN energy_value SIMILAR TO '[0-9]+([.][0-9]+)?'
         THEN CASE WHEN energy_unit = 'wh' THEN CAST(energy_value AS DOUBLE) / 1000.0
                   ELSE CAST(energy_value AS DOUBLE) END
         ELSE NULL END                                                AS energy_raw_kwh,
    -- values above 1000 V lost their decimal point (2246.6 means 224.66 V)
    CASE WHEN voltage_v SIMILAR TO '[0-9]+([.][0-9]+)?'
         THEN CASE WHEN CAST(voltage_v AS DOUBLE) > 1000 THEN CAST(voltage_v AS DOUBLE) / 10.0
                   ELSE CAST(voltage_v AS DOUBLE) END
         ELSE NULL END                                                AS voltage,
    CASE WHEN solar_output_kwh SIMILAR TO '[0-9]+([.][0-9]+)?'
         THEN CAST(solar_output_kwh AS DOUBLE) ELSE 0.0 END           AS solar_kwh,
    CASE WHEN outdoor_temp_c SIMILAR TO '-?[0-9]+([.][0-9]+)?'
         THEN CAST(outdoor_temp_c AS DOUBLE) ELSE NULL END            AS outdoor_temp
  FROM FLOWFILE
) t
