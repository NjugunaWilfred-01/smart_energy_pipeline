# smart_energy_pipeline
This project simulates a small but production-like data engineering pipeline for an energy company (e.g., ENGIE). It demonstrates ingestion of smart meter readings as both streaming (via Kafka) and batch (CSV/Parquet), transformation using SQL + Python, and workflow orchestration with Airflow. The pipeline ends with clean, aggregated tables stored in Postgres that are suitable for reporting or downstream ML.

Why this impresses interviewers:

Shows practical knowledge of SQL and Python for data processing.

Demonstrates ability to set up streaming ingestion with Kafka.

Proves understanding of orchestration and scheduling with Airflow.

Illustrates end-to-end thinking: ingestion → staging → transformation → production tables.