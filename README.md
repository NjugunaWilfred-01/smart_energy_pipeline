# Smart Energy Data Pipeline

**Real-Time & Batch Processing with Kafka, SQL, and Airflow**

---

## Project Summary (What this is and why it matters)

This project simulates a small but production-like data engineering pipeline for an energy company (e.g., ENGIE). It demonstrates ingestion of **smart meter** readings as both **streaming** (via Kafka) and **batch** (CSV/Parquet), transformation using **SQL + Python**, and workflow orchestration with **Airflow**. The pipeline ends with clean, aggregated tables stored in Postgres that are suitable for reporting or downstream ML.

Why this impresses interviewers:

* Shows practical knowledge of **SQL** and **Python** for data processing.
* Demonstrates ability to set up **streaming ingestion** with **Kafka**.
* Proves understanding of **orchestration** and scheduling with **Airflow**.
* Illustrates end-to-end thinking: ingestion → staging → transformation → production tables.

---

## MVP Scope (what you'll deliver by tomorrow)

1. A `docker-compose.yml` that brings up:

   * Kafka + Zookeeper (via Bitnami images)
   * Postgres (for staging & warehouse)
   * (Optional) Instructions for running Airflow locally (Airflow in Docker requires extra steps)

2. Python scripts:

   * `data_generator.py` — synthetic smart meter dataset generator (CSV and stream).
   * `kafka_producer.py` — sends generated events to Kafka topic `smart_meter_stream`.
   * `kafka_consumer.py` — consumes from Kafka and writes to Postgres table `raw_meter_data`.

3. SQL transformation files:

   * `create_tables.sql` — creates `raw_meter_data`, `household_daily_consumption`, `anomalies`.
   * `daily_consumption.sql` — SQL used by Airflow or Python to create aggregates.
   * `anomalies.sql` — detect sudden usage spikes.

4. Airflow DAG:

   * `energy_pipeline_dag.py` — orchestrates: load batch CSV (if present), run transformations, and mark anomalies.

5. A clean `README.md` (this document) with run instructions and a short interview pitch.

---

## File / Directory Structure

```
smart-energy-pipeline/
│── README.md
│── docker-compose.yml
│── requirements.txt
│
├── dags/
│   └── energy_pipeline_dag.py
│
├── scripts/
│   ├── data_generator.py
│   ├── kafka_producer.py
│   └── kafka_consumer.py
│
├── sql/
│   ├── create_tables.sql
│   ├── daily_consumption.sql
│   └── anomalies.sql
│
├── data/
│   └── smart_meter_data.csv   # optional batch file
│
└── notebooks/
    └── analysis.ipynb
```

---

## Quick Project Pitch (what to say in the interview)

> "I built an end-to-end data pipeline that simulates smart meter telemetry. It ingests streaming data through Kafka, persists raw events to Postgres, and runs scheduled transformations using Airflow to produce clean, analytical tables such as `household_daily_consumption` and `anomalies`. The pipeline demonstrates my ability to design scalable ingestion (Kafka), write performant SQL transformations, and orchestrate workflows with Airflow — skills I know ENGIE values for managing grid telemetry and operational analytics."

---

## Setup & Run (MVP quick start)

> **Assumptions:** Docker & Docker Compose installed, Python 3.10+ available locally (for running scripts).

1. Start required infrastructure (Kafka + Postgres):

```bash
# from repo root
docker-compose up -d
```

2. Create DB schema

```bash
# Install dependencies locally (optional)
pip install -r requirements.txt

# Run SQL to create tables (replace creds if you changed them)
psql "postgresql://postgres:postgres@localhost:5432/smart_energy" -f sql/create_tables.sql
```

3. Start the Kafka producer (simulates streaming readings):

```bash
python scripts/kafka_producer.py --rate 1
```

4. Start the Kafka consumer (writes to Postgres):

```bash
python scripts/kafka_consumer.py
```

5. (Optional) Start Airflow and place DAG in your Airflow `dags` folder. The DAG runs SQL transformations to populate analytical tables.

---

## How to present this in the case presentation

1. Show the pipeline diagram (explain each component).
2. Demonstrate the Kafka producer sending events (show logs).
3. Show raw data in Postgres and the SQL used to transform it (explain aggregations).
4. Run the Airflow DAG (or describe how it would run) and show output tables and anomaly detection results.
5. Explain scaling: partitioning Kafka topics by region, using distributed consumers, moving analytical tables to BigQuery/Redshift, and adding metrics/monitoring.

---

## Files (scaffolded; drop these into the paths above)

Below are the core files. Copy them into the project as-is.

### `docker-compose.yml`

```yaml
version: '3.8'
services:
  zookeeper:
    image: bitnami/zookeeper:latest
    environment:
      - ALLOW_ANONYMOUS_LOGIN=yes
    ports:
      - '2181:2181'

  kafka:
    image: bitnami/kafka:latest
    environment:
      - KAFKA_BROKER_ID=1
      - KAFKA_ZOOKEEPER_CONNECT=zookeeper:2181
      - KAFKA_LISTENERS=PLAINTEXT://:9092
      - KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://kafka:9092
      - ALLOW_PLAINTEXT_LISTENER=yes
    ports:
      - '9092:9092'
    depends_on:
      - zookeeper

  postgres:
    image: postgres:15
    environment:
      POSTGRES_DB: smart_energy
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: postgres
    ports:
      - '5432:5432'
    volumes:
      - pgdata:/var/lib/postgresql/data

volumes:
  pgdata:
```

---

### `requirements.txt`

```
kafka-python==2.0.2
psycopg2-binary==2.9.7
pandas==2.2.2
sqlalchemy==2.0.21
python-dateutil==2.8.2
faker==18.9.0
```

---

### `sql/create_tables.sql`

```sql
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
```

---

### `sql/daily_consumption.sql`

```sql
INSERT INTO household_daily_consumption (household_id, day, total_kwh)
SELECT household_id, DATE(ts) AS day, SUM(energy_kwh) AS total_kwh
FROM raw_meter_data
GROUP BY household_id, DATE(ts)
ON CONFLICT (household_id, day) DO UPDATE
SET total_kwh = EXCLUDED.total_kwh;
```

---

### `sql/anomalies.sql`

```sql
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
```

---

### `scripts/data_generator.py`

```python
# generates a CSV batch file of synthetic smart meter readings
import csv
import random
from datetime import datetime, timedelta
from faker import Faker

fake = Faker()

NUM_HOUSEHOLDS = 200
DAYS = 7

start = datetime.now() - timedelta(days=DAYS)
rows = []
for h in range(1, NUM_HOUSEHOLDS + 1):
    for day in range(DAYS * 24 * 4):  # 15-min intervals
        ts = start + timedelta(minutes=15 * day)
        energy = max(0.01, random.gauss(0.5, 0.3))  # kWh per 15-min
        rows.append({
            'ts': ts.strftime('%Y-%m-%d %H:%M:%S'),
            'household_id': h,
            'energy_kwh': round(energy, 4),
            'location': fake.city()
        })

with open('data/smart_meter_data.csv', 'w', newline='') as f:
    writer = csv.DictWriter(f, fieldnames=['ts','household_id','energy_kwh','location'])
    writer.writeheader()
    for r in rows:
        writer.writerow(r)

print('Wrote data/smart_meter_data.csv with', len(rows), 'rows')
```

---

### `scripts/kafka_producer.py`

```python
import argparse
import json
import time
import random
from datetime import datetime
from kafka import KafkaProducer

TOPIC = 'smart_meter_stream'

producer = KafkaProducer(bootstrap_servers='localhost:9092', value_serializer=lambda v: json.dumps(v).encode('utf-8'))

def make_event(household_id=None):
    if household_id is None:
        household_id = random.randint(1, 500)
    return {
        'ts': datetime.utcnow().isoformat(),
        'household_id': household_id,
        'energy_kwh': round(max(0.01, random.gauss(0.5, 0.3)), 4),
        'location': 'Nairobi'
    }

if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--rate', type=float, default=1.0, help='events per second')
    args = parser.parse_args()

    interval = 1.0 / args.rate
    print(f'Starting producer at {args.rate} events/sec (interval {interval}s)')
    try:
        while True:
            evt = make_event()
            producer.send(TOPIC, evt)
            print('sent', evt)
            time.sleep(interval)
    except KeyboardInterrupt:
        print('Stopping producer')
        producer.flush()
```

---

### `scripts/kafka_consumer.py`

```python
import json
from kafka import KafkaConsumer
import psycopg2
from psycopg2.extras import execute_values

TOPIC = 'smart_meter_stream'

consumer = KafkaConsumer(TOPIC, bootstrap_servers='localhost:9092', value_deserializer=lambda m: json.loads(m.decode('utf-8')))

conn = psycopg2.connect(host='localhost', dbname='smart_energy', user='postgres', password='postgres')

BATCH_SIZE = 100

def flush_batch(rows):
    with conn.cursor() as cur:
        execute_values(cur,
            "INSERT INTO raw_meter_data (ts, household_id, energy_kwh, location) VALUES %s",
            rows
        )
        conn.commit()

batch = []
print('Starting consumer, writing to Postgres...')
for msg in consumer:
    v = msg.value
    row = (v['ts'], int(v['household_id']), float(v['energy_kwh']), v.get('location'))
    batch.append(row)
    if len(batch) >= BATCH_SIZE:
        flush_batch(batch)
        print('Flushed', len(batch), 'rows')
        batch = []

# on exit flush
if batch:
    flush_batch(batch)
```

---

### `dags/energy_pipeline_dag.py`

```python
# Airflow DAG that runs two Python tasks: run_daily_consumption and run_anomaly_detection
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import psycopg2

DEFAULT_ARGS = {
    'owner': 'you',
    'depends_on_past': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='energy_pipeline',
    default_args=DEFAULT_ARGS,
    description='Simple pipeline to aggregate smart meter data',
    schedule_interval='@hourly',
    start_date=datetime(2025, 1, 1),
    catchup=False,
) as dag:

    def run_sql_file(sql_path: str):
        conn = psycopg2.connect(host='postgres', dbname='smart_energy', user='postgres', password='postgres')
        with open(sql_path, 'r') as f:
            sql = f.read()
        with conn.cursor() as cur:
            cur.execute(sql)
            conn.commit()
        conn.close()

    def do_daily_consumption():
        run_sql_file('/opt/airflow/sql/daily_consumption.sql')

    def do_anomalies():
        run_sql_file('/opt/airflow/sql/anomalies.sql')

    t1 = PythonOperator(task_id='daily_consumption', python_callable=do_daily_consumption)
    t2 = PythonOperator(task_id='anomaly_detection', python_callable=do_anomalies)

    t1 >> t2
```

> **Note:** The DAG expects SQL files to be available under Airflow container path `/opt/airflow/sql/`. When running Airflow with Docker Compose, mount the repository `sql/` into that path.


