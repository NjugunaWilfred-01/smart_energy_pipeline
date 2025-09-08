CREATE TABLE IF NOT EXISTS raw_meter_data (
id SERIAL PRIMARY KEY,
ts TIMESTAMP NOT NULL,
household_id INTEGER NOT NULL,
energy_kwh NUMERIC NOT NULL,
location TEXT
);


CREATE TABLE IF NOT EXISTS household_daily_consumption (
household_id INTEGER,
day DATE,
total_kwh NUMERIC,
PRIMARY KEY (household_id, day)
);


CREATE TABLE IF NOT EXISTS anomalies (
id SERIAL PRIMARY KEY,
household_id INTEGER,
ts TIMESTAMP,
energy_kwh NUMERIC,
reason TEXT
);