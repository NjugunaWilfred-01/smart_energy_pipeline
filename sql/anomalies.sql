-- detect readings > mean + 4*stddev for that household over the past 30 days
WITH stats AS (
SELECT household_id, AVG(energy_kwh) AS mu, STDDEV_POP(energy_kwh) AS sigma
FROM raw_meter_data
WHERE ts >= now() - INTERVAL '30 days'
GROUP BY household_id
)
INSERT INTO anomalies (household_id, ts, energy_kwh, reason)
SELECT r.household_id, r.ts, r.energy_kwh, 'spike_over_4sigma'
FROM raw_meter_data r
JOIN stats s ON r.household_id = s.household_id
WHERE r.ts >= now() - INTERVAL '1 day'
AND r.energy_kwh > (s.mu + 4 * s.sigma);