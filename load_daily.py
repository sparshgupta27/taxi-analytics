import pandas as pd
import psycopg

df = pd.read_csv("data/processed/daily_metrics.csv")
df["pickup_date"] = pd.to_datetime(df["pickup_date"]).dt.date

with psycopg.connect(
    host="127.0.0.1",
    port=15432,
    dbname="taxi_analytics",
    user="taxi_user"
) as conn:

    with conn.cursor() as cur:

        cur.execute("""
            CREATE TABLE IF NOT EXISTS daily_metrics (
                pickup_date DATE PRIMARY KEY,
                total_trips BIGINT,
                total_charges NUMERIC(16,2),
                avg_fare NUMERIC(10,2),
                avg_distance DOUBLE PRECISION,
                avg_duration DOUBLE PRECISION
            )
        """)

        cur.executemany("""
            INSERT INTO daily_metrics
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (pickup_date)
            DO UPDATE SET
                total_trips = EXCLUDED.total_trips,
                total_charges = EXCLUDED.total_charges,
                avg_fare = EXCLUDED.avg_fare,
                avg_distance = EXCLUDED.avg_distance,
                avg_duration = EXCLUDED.avg_duration
        """, list(df.itertuples(index=False, name=None)))

print("Data successfully loaded!")

