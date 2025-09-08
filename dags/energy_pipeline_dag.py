# Airflow DAG that runs two SQL tasks: daily consumption aggregation and anomaly detection
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
import psycopg2
import os


DEFAULT_ARGS = {
'owner': 'you',
'depends_on_past': False,
'retries': 1,
'retry_delay': timedelta(minutes=5),
}


SQL_DIR = '/opt/airflow/sql'


with DAG(
dag_id='energy_pipeline',
default_args=DEFAULT_ARGS,
description='Simple pipeline to aggregate smart meter data',
schedule_interval='@hourly',
start_date=datetime(2025, 1, 1),
catchup=False,
) as dag:


def run_sql_file(sql_path: str):
# connection uses Airflow's environment pointing to Postgres
conn = psycopg2.connect(host=os.environ.get('PG_HOST','postgres'), dbname=os.environ.get('PG_DB','smart_energy'), user=os.environ.get('PG_USER','postgres'), password=os.environ.get('PG_PASSWORD','postgres'))
with open(sql_path, 'r') as f:
sql = f.read()
with conn.cursor() as cur:
cur.execute(sql)
conn.commit()
conn.close()


def do_daily_consumption():
run_sql_file(os.path.join(SQL_DIR, 'daily_consumption.sql'))


def do_anomalies():
run_sql_file(os.path.join(SQL_DIR, 'anomalies.sql'))


t1 = PythonOperator(task_id='daily_consumption', python_callable=do_daily_consumption)
t2 = PythonOperator(task_id='anomaly_detection', python_callable=do_anomalies)


t1 >> t2