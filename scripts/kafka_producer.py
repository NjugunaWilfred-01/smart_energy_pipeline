import argparse
import json
import time
import random
from datetime import datetime
from kafka import KafkaProducer


TOPIC = 'smart_meter_stream'
BOOTSTRAP = 'localhost:9092'


producer = KafkaProducer(bootstrap_servers=BOOTSTRAP, value_serializer=lambda v: json.dumps(v).encode('utf-8'))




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
parser.add_argument('--bootstrap', type=str, default=BOOTSTRAP)
args = parser.parse_args()


interval = 1.0 / args.rate
producer = KafkaProducer(bootstrap_servers=args.bootstrap, value_serializer=lambda v: json.dumps(v).encode('utf-8'))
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