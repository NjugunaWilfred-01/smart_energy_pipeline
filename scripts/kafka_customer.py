import json
import time
import os
from kafka import KafkaConsumer
import psycopg2
from psycopg2.extras import execute_values


TOPIC = 'smart_meter_stream'
BOOTSTRAP = os.environ.get('KAFKA_BOOTSTRAP', 'localhost:9092')


consumer = KafkaConsumer(TOPIC, bootstrap_servers=BOOTSTRAP, value_deserializer=lambda m: json.loads(m.decode('utf-8')))


DB_CONN = dict(host=os.environ.get('PG_HOST', 'localhost'), dbname=os.environ.get('PG_DB', 'smart_energy'), user=os.environ.get('PG_USER','postgres'), password=os.environ.get('PG_PASSWORD','postgres'))


BATCH_SIZE = 200




def get_conn():
conn = psycopg2.connect(host=DB_CONN['host'], dbname=DB_CONN['dbname'], user=DB_CONN['user'], password=DB_CONN['password'])
return conn




def flush_batch(conn, rows):
with conn.cursor() as cur:
execute_values(cur,
"INSERT INTO raw_meter_data (ts, household_id, energy_kwh, location) VALUES %s",
rows
)
conn.commit()




if __name__ == '__main__':
conn = get_conn()
batch = []
print('Starting consumer, writing to Postgres...')
try:
for msg in consumer:
v = msg.value
row = (v['ts'], int(v['household_id']), float(v['energy_kwh']), v.get('location'))
batch.append(row)
if len(batch) >= BATCH_SIZE:
flush_batch(conn, batch)
print('Flushed', len(batch), 'rows')
batch = []
# small sleep to avoid tight loop
time.sleep(0.01)
except KeyboardInterrupt:
print('Stopping consumer')
finally:
if batch:
flush_batch(conn, batch)
conn.close()