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
for day in range(DAYS * 24 * 4): # 15-min intervals
ts = start + timedelta(minutes=15 * day)
energy = max(0.01, random.gauss(0.5, 0.3)) # kWh per 15-min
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