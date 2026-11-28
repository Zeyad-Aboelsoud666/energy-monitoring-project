-- QueryRecord "fix unit labels" (relationship: fixed)
-- Some meters send Watts but label them "kW": e.g. power 3.000 "kW" for a water
-- heater in standby while its energy counter says 0.0030 kWh for that hour.
-- Cross-check: if power_value / 1000 matches the energy counter (within 50 %),
-- the value is really in Watts, so we relabel the unit as 'w'.
-- All other columns are passed through unchanged.
--
-- Why one WHEN per check instead of "... AND ... AND ..."? SQL does not promise
-- to stop at the first false AND, so CAST('' AS DOUBLE) could still run and
-- fail. CASE checks its WHENs in order and stops at the first true one.
SELECT reading_id, "timestamp", site_id, site_type, city, meter_id, device_id, device_name,
       power_value,
       TRIM(CASE
         WHEN power_unit IS NULL OR power_unit <> 'kw'                        THEN power_unit
         WHEN power_value  IS NULL OR power_value  NOT SIMILAR TO '[0-9]+([.][0-9]+)?' THEN power_unit
         WHEN energy_value IS NULL OR energy_value NOT SIMILAR TO '[0-9]+([.][0-9]+)?' THEN power_unit
         WHEN CAST(energy_value AS DOUBLE) <= 0                               THEN power_unit
         WHEN ABS(CAST(power_value AS DOUBLE) / 1000.0
                  - CAST(energy_value AS DOUBLE) / (CASE WHEN energy_unit = 'wh' THEN 1000.0 ELSE 1.0 END))
              <= 0.5 * CAST(energy_value AS DOUBLE) / (CASE WHEN energy_unit = 'wh' THEN 1000.0 ELSE 1.0 END)
                                                                              THEN 'w'
         ELSE power_unit
       END) AS power_unit,
       energy_value, energy_unit, voltage_v, solar_output_kwh, outdoor_temp_c, status, notes,
       etl_processed_at, device_canonical
FROM FLOWFILE
