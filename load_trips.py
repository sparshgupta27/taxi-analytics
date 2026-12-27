import psycopg
import pyarrow.parquet as pq
import time

start = time.perf_counter()

columns = [
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "PULocationID",
    "DOLocationID",
    "passenger_count",
    "trip_distance",
    "fare_amount",
    "total_amount",
    "trip_duration_minutes"
]

file = pq.ParquetFile("data/processed/taxi_clean.parquet")

with psycopg.connect(
    host="127.0.0.1",
    port=15432,
    dbname="taxi_analytics",
    user="taxi_user"
) as conn:

    with conn.cursor() as cur:

        cur.execute("""
            CREATE TABLE IF NOT EXISTS taxi_trips (
                pickup_at TIMESTAMP,
                dropoff_at TIMESTAMP,
                pickup_zone INT,
                dropoff_zone INT,
                passenger_count DOUBLE PRECISION,
                distance DOUBLE PRECISION,
                fare NUMERIC(16,2),
                total_amount NUMERIC(16,2),
                duration DOUBLE PRECISION
            )
        """)

        cur.execute("TRUNCATE TABLE taxi_trips")

        loaded = 0

        with cur.copy("COPY taxi_trips FROM STDIN") as copy:

            for batch in file.iter_batches(
                batch_size=100000,
                columns=columns
            ):
                records = batch.to_pylist()

                for record in records:
                    copy.write_row(
                        tuple(record[c] for c in columns)
                    )

                loaded += len(records)
                print("Rows processed:", loaded)

elapsed = time.perf_counter() - start

print("Total records loaded:", loaded)
print("Time taken:", round(elapsed, 2), "seconds")
print("Rows per second:", round(loaded / elapsed))