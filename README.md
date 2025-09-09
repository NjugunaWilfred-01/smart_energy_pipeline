# Smart Energy Data Pipeline

**Real-Time & Batch Processing with Kafka, SQL, and Airflow**

---

## Project Summary

This project simulates a small but production-like data engineering pipeline for an energy company (e.g., ENGIE). It demonstrates ingestion of **smart meter** readings as both **streaming** (via Kafka) and **batch** (CSV/Parquet), transformation using **SQL + Python**, and workflow orchestration with **Airflow**. The pipeline ends with clean, aggregated tables stored in Postgres that are suitable for reporting or downstream ML.

Why this impresses interviewers:

* Shows practical knowledge of **SQL** and **Python** for data processing.
* Demonstrates ability to set up **streaming ingestion** with **Kafka**.
* Proves understanding of **orchestration** and scheduling with **Airflow**.
* Illustrates end-to-end thinking: ingestion → staging → transformation → production tables.

---

## MVP Scope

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

---



