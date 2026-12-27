import json
import time
from collections import defaultdict
from decimal import Decimal
from confluent_kafka import Consumer, KafkaError

consumer = Consumer({
    "bootstrap.servers": "127.0.0.1:19092",
    "group.id": "taxi-window-demo",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,
    "enable.partition.eof": True
})

consumer.subscribe(["taxi-trips"])

windows = defaultdict(lambda: [0, Decimal("0")])
seen = set()
finished = set()

deadline = time.monotonic() + 60

try:
    while len(finished) < 3:

        if time.monotonic() > deadline:
            raise TimeoutError("Replay did not complete")

        msg = consumer.poll(1.0)

        if msg is None:
            continue

        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                finished.add(msg.partition())
                continue

            raise RuntimeError(str(msg.error()))

        finished.discard(msg.partition())
        event = json.loads(msg.value())

        if event["event_id"] in seen:
            continue

        seen.add(event["event_id"])

        minute = event["pickup_at"][:16]

        windows[minute][0] += 1
        windows[minute][1] += Decimal(str(event["total"]))

finally:
    consumer.close()

for minute, metrics in sorted(windows.items()):
    print(
        minute,
        "Trips:", metrics[0],
        "Charges:", round(metrics[1], 2)
    )

print("Unique events processed:", len(seen))
print("Total windows:", len(windows))