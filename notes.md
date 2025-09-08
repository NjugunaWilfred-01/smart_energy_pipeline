Start core infra:
docker-compose up -d


2. Create DB schema:
# either use psql container or local psql client
psql "postgresql://postgres:postgres@localhost:5432/smart_energy" -f sql/create_tables.sql


3. (Optional) generate batch data:
python scripts/data_generator.py
python scripts/load_batch_to_db.py


4. Start kafka consumer (writes streaming events to Postgres):
KAFKA_BOOTSTRAP=localhost:9092 PG_HOST=localhost PG_DB=smart_energy PG_USER=postgres PG_PASSWORD=postgres python scripts/kafka_consumer.py


5. Start kafka producer (generate live events):
python scripts/kafka_producer.py --rate 2


6. Start Airflow webserver (if using local Airflow con