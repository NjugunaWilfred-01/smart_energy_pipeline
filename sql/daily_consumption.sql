INSERT INTO household_daily_consumption (household_id, day, total_kwh)
SELECT household_id, DATE(ts) AS day, SUM(energy_kwh) AS total_kwh
FROM raw_meter_data
GROUP BY household_id, DATE(ts)
ON CONFLICT (household_id, day) DO UPDATE
SET total_kwh = EXCLUDED.total_kwh;