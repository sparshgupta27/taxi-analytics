import pandas as pd
import json
import time
from confluent_kafka import Producer

SPEED = 60

start_time = pd.Timestamp("2024-01-25 18:30:00")
end_time = pd.Timestamp("2024-01-25 19:00:00")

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
    start_time, end_time, inclusive="left"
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

clock = time.perf_counter()

for i, row in enumerate(df.itertuples(), 1):

    gap = (
        row.tpep_pickup_datetime - start_time
    ).total_seconds()

    target = clock + gap / SPEED

    time.sleep(max(0, target - time.perf_counter()))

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

    if i % 500 == 0:
        print("Events queued:", i)

remaining = producer.flush(30)

if errors or remaining:
    raise RuntimeError("Some messages failed delivery")

print("Replay finished:", len(df), "events")