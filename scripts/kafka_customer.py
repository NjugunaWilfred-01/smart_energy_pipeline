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