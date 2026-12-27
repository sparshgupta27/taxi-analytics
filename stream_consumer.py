import json
import psycopg
from confluent_kafka import Consumer, TopicPartition

consumer = Consumer({
    "bootstrap.servers": "127.0.0.1:19092",
    "group.id": "taxi-db",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False
})

consumer.subscribe(["taxi-trips"])

try:
    with psycopg.connect(
        host="127.0.0.1",
        port=15432,
        dbname="taxi_analytics",
        user="taxi_user",
        autocommit=True
    ) as conn:

        conn.execute("""
            CREATE TABLE IF NOT EXISTS stream_events (
                event_id TEXT PRIMARY KEY,
                pickup_at TIMESTAMP,
                zone INT,
                total_amount NUMERIC(16,2),
                distance DOUBLE PRECISION
            )
        """)

        print("Waiting for Kafka events...")

        while True:

            messages = consumer.consume(
                num_messages=500,
                timeout=2.0
            )

            if not messages:
                continue

            rows = []
            offsets = {}

            for msg in messages:

                if msg.error():
                    raise RuntimeError(str(msg.error()))

                event = json.loads(msg.value())

                rows.append((
                    event["event_id"],
                    event["pickup_at"],
                    event["zone"],
                    event["total"],
                    event["distance"]
                ))

                offsets[(msg.topic(), msg.partition())] = (
                    msg.offset() + 1
                )

            with conn.transaction():
                with conn.cursor() as cur:
                    cur.executemany("""
                        INSERT INTO stream_events
                        VALUES (%s, %s, %s, %s, %s)
                        ON CONFLICT (event_id) DO NOTHING
                    """, rows)

            consumer.commit(
                offsets=[
                    TopicPartition(t, p, o)
                    for (t, p), o in offsets.items()
                ],
                asynchronous=False
            )

            print("Processed:", len(rows), "events")

except KeyboardInterrupt:
    print("Consumer stopped")

finally:
    consumer.close()