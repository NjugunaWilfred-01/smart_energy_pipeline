# generates a CSV batch file of synthetic smart meter readings
import csv
import random
import os
from datetime import datetime, timedelta
from faker import Faker


fake = Faker()


NUM_HOUSEHOLDS = 200
DAYS = 7
OUTPUT_DIR = os.path.join(os.path.dirname(__file__), '..', 'data')


if __name__ == '__main__':
os.makedirs(OUTPUT_DIR, exist_ok=True)
start = datetime.utcnow() - timedelta(days=DAYS)
rows = []
interval_minutes = 15
periods_per_household = int((24 * 60 / interval_minutes) * DAYS)


for h in range(1, NUM_HOUSEHOLDS + 1):
for p in range(periods_per_household):
ts = start + timedelta(minutes=interval_minutes * p)
energy = max(0.01, random.gauss(0.5, 0.3)) # kWh per 15-min
rows.append({
'ts': ts.strftime('%Y-%m-%d %H:%M:%S'),
'household_id': h,
'energy_kwh': round(energy, 4),
'location': fake.city()
})


out_path = os.path.join(OUTPUT_DIR, 'smart_meter_data.csv')
with open(out_path, 'w', newline='') as f:
writer = csv.DictWriter(f, fieldnames=['ts','household_id','energy_kwh','location'])
writer.writeheader()
for r in rows:
writer.writerow(r)


print('Wrote', out_path, 'with', len(rows), 'rows')