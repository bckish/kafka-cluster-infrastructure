"""Synthetic checkout event demo; SQLite projection is idempotent on event ID."""
import argparse
import json
import sqlite3
import time
from confluent_kafka import Consumer, Producer

TOPIC = "synthetic-projection"
FIRST = [{"id": "demo-001", "amount_cents": 100}, {"id": "demo-001", "amount_cents": 100},
         {"id": "demo-001", "amount_cents": 101}, {"id": "demo-002", "amount_cents": 200}]
LAST = [{"id": "demo-003", "amount_cents": 300}]


def publish(events):
    failures = []
    producer = Producer({"bootstrap.servers": "kafka:9092", "enable.idempotence": True})
    def delivered(err, message):
        if err is not None:
            failures.append(str(err))
    for item in events:
        producer.produce(TOPIC, key=item["id"], value=json.dumps(item), on_delivery=delivered)
    if producer.flush(20) != 0 or failures:
        raise RuntimeError("delivery failed")


def apply_event(db, event):
    ident, amount = event["id"], event["amount_cents"]
    if not isinstance(ident, str) or not ident.startswith("demo-") or type(amount) is not int or not 0 < amount <= 100000:
        raise ValueError("invalid synthetic event")
    with db:
        row = db.execute("SELECT amount FROM projection WHERE id=?", (ident,)).fetchone()
        if row:
            return "duplicate" if row[0] == amount else "conflict"
        db.execute("INSERT INTO projection VALUES (?,?)", (ident, amount))
        return "inserted"


def consume(count, commit, expected):
    db = sqlite3.connect("/state/ledger.db")
    db.execute("CREATE TABLE IF NOT EXISTS projection (id TEXT PRIMARY KEY, amount INTEGER NOT NULL)")
    consumer = Consumer({"bootstrap.servers": "kafka:9092", "group.id": "synthetic-projection-worker", "auto.offset.reset": "earliest", "enable.auto.commit": False, "enable.auto.offset.store": False})
    consumer.subscribe([TOPIC])
    outcomes = {"inserted": 0, "duplicate": 0, "conflict": 0}
    try:
        deadline = time.monotonic() + 60
        while sum(outcomes.values()) < count and time.monotonic() < deadline:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise RuntimeError(str(message.error()))
            outcomes[apply_event(db, json.loads(message.value()))] += 1
            if commit:
                consumer.commit(message=message, asynchronous=False)
        assert sum(outcomes.values()) == count, outcomes
        assert outcomes == dict(zip(("inserted", "duplicate", "conflict"), expected)), outcomes
        rows = db.execute("SELECT id,amount FROM projection ORDER BY id").fetchall()
        wanted = [("demo-001", 100), ("demo-002", 200)] + ([("demo-003", 300)] if expected == [1, 0, 0] else [])
        assert rows == wanted, rows
        print(json.dumps({"outcomes": outcomes, "rows": rows}))
    finally:
        consumer.close()
        db.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("first", "last", "consume"))
    parser.add_argument("--count", type=int)
    parser.add_argument("--commit", action="store_true")
    parser.add_argument("--expected", type=int, nargs=3)
    args = parser.parse_args()
    if args.mode == "consume":
        consume(args.count, args.commit, args.expected)
    else:
        publish(FIRST if args.mode == "first" else LAST)
