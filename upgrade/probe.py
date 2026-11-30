"""Synthetic upgrade continuity probe with explicit consumer group commits."""
import sys
import time
from confluent_kafka import Consumer, Producer

TOPIC = "synthetic-upgrade"
EVENTS = [f"demo-upgrade-{index}" for index in range(1, 5)]


def publish(values):
    results = []
    producer = Producer({"bootstrap.servers": "kafka:9092", "enable.idempotence": True, "message.timeout.ms": 15000})
    for value in values:
        producer.produce(TOPIC, value=value, on_delivery=lambda error, _: results.append(error))
    assert producer.flush(20) == 0 and results == [None] * len(values)


def consume(group, expected):
    consumer = Consumer({"bootstrap.servers": "kafka:9092", "group.id": group, "auto.offset.reset": "earliest", "enable.auto.commit": False})
    received = []
    try:
        consumer.subscribe([TOPIC])
        deadline = time.monotonic() + 45
        while len(received) < len(expected) and time.monotonic() < deadline:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise RuntimeError(str(message.error()))
            received.append(message.value().decode())
            if len(received) == len(expected):
                consumer.commit(message=message, asynchronous=False)
        assert received == expected, f"expected {expected}, got {received}"
    finally:
        consumer.close()


mode = sys.argv[1]
if mode == "initial":
    publish(EVENTS[:2]); consume("upgrade-continuity", EVENTS[:2])
elif mode == "before-finalize":
    publish(EVENTS[2:3]); consume("upgrade-continuity", EVENTS[2:3])
elif mode == "after-finalize":
    publish(EVENTS[3:]); consume("upgrade-continuity", EVENTS[3:]); consume("upgrade-replay", EVENTS)
else:
    raise SystemExit("invalid mode")
print(f"PASS: {mode} records and committed offsets verified")
