import pandas as pd
import json
import time
from confluent_kafka import Producer

df = pd.read_parquet(
    "data/processed/taxi_clean.parquet",
    columns=[
        "tpep_pickup_datetime",
        "PULocationID",
        "total_amount",
        "trip_distance"
    ]
)

df = df[df["tpep_pickup_datetime"].between(
    "2024-01-25 18:00:00",
    "2024-01-25 18:30:00",
    inclusive="left"
)]

df = df.sort_values("tpep_pickup_datetime", kind="stable")

producer = Producer({
    "bootstrap.servers": "127.0.0.1:19092",
    "enable.idempotence": True
})

errors = []

def delivery_report(err, msg):
    if err is not None:
        errors.append(str(err))

start = time.perf_counter()

for row in df.itertuples():

    event = {
        "event_id": f"jan2024-{row.Index}",
        "pickup_at": row.tpep_pickup_datetime.isoformat(),
        "zone": row.PULocationID,
        "total": row.total_amount,
        "distance": row.trip_distance
    }

    producer.produce(
        "taxi-trips",
        key=str(row.PULocationID),
        value=json.dumps(event),
        callback=delivery_report
    )

    producer.poll(0)

remaining = producer.flush(30)

if errors or remaining:
    raise RuntimeError("Some Kafka messages failed delivery")

elapsed = time.perf_counter() - start

print("Events sent:", len(df))
print("Time taken:", round(elapsed, 2), "seconds")