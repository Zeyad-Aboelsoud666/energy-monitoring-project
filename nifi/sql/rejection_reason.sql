CASE
  WHEN reading_id IS NULL OR TRIM(reading_id) = '' THEN 'missing_reading_id'
  WHEN "timestamp" IS NULL OR TRIM("timestamp") = '' THEN 'missing_timestamp'
  WHEN "timestamp" NOT SIMILAR TO '[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z' THEN 'bad_timestamp_format'
  WHEN site_id IS NULL OR site_id NOT IN ('SITE-001','SITE-002','SITE-003','SITE-004','SITE-005','SITE-006','SITE-007','SITE-008') THEN 'unknown_site'
  WHEN device_canonical IS NULL THEN 'unknown_device'
  WHEN power_value IS NULL OR power_value NOT SIMILAR TO '-?[0-9]+([.][0-9]+)?' THEN 'missing_power'
  WHEN CAST(power_value AS DOUBLE) < 0 THEN 'negative_power'
  WHEN power_unit IS NULL OR power_unit NOT IN ('w','watt','kw') THEN 'unknown_power_unit'
  WHEN (CASE WHEN power_unit = 'kw' THEN CAST(power_value AS DOUBLE) ELSE CAST(power_value AS DOUBLE) / 1000.0 END)
       > (CASE WHEN site_type IN ('factory','industrial') THEN 60.0
               WHEN site_type IN ('building','commercial') THEN 40.0
               ELSE 10.0 END) THEN 'power_out_of_range'
  ELSE NULL
END
