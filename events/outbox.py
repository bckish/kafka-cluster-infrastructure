"""Synthetic transactional outbox demo: SQLite atomic write, Kafka relay and idempotent projection."""
import argparse
import json
import re
import sqlite3
import time

from confluent_kafka import Consumer, Producer

from worker import apply_event

TOPIC = "synthetic-outbox"
DB = "/state/outbox.db"


def connect(path=DB):
    db = sqlite3.connect(path)
    db.execute("PRAGMA foreign_keys=ON")
    db.executescript("""
        CREATE TABLE IF NOT EXISTS payments (id TEXT PRIMARY KEY, amount INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS outbox (id TEXT PRIMARY KEY REFERENCES payments(id), payload TEXT NOT NULL, sent INTEGER NOT NULL DEFAULT 0);
    """)
    return db


def record(db, ident, amount, fail=False):
    if not isinstance(ident, str) or not re.fullmatch(r"demo-[a-z0-9-]{1,48}", ident) or type(amount) is not int or not 1 <= amount <= 100000:
        raise ValueError("invalid synthetic payment")
    with db:
        row = db.execute("SELECT amount FROM payments WHERE id=?", (ident,)).fetchone()
        if row is not None:
            return "duplicate" if row[0] == amount else "conflict"
        db.execute("INSERT INTO payments VALUES (?,?)", (ident, amount))
        if fail:
            raise RuntimeError("simulated transaction failure before outbox insert")
        payload = json.dumps({"id": ident, "amount_cents": amount}, sort_keys=True)
        db.execute("INSERT INTO outbox(id,payload) VALUES (?,?)", (ident, payload))
    return "recorded"


def prepare():
    with connect() as db:
        assert record(db, "demo-001", 100) == "recorded"
        assert record(db, "demo-001", 100) == "duplicate"
        assert record(db, "demo-001", 101) == "conflict"
        try:
            record(db, "demo-aborted", 999, fail=True)
        except RuntimeError:
            pass
        else:
            raise AssertionError("failure injection did not happen")
        assert record(db, "demo-002", 200) == "recorded"
        assert db.execute("SELECT count(*) FROM payments").fetchone()[0] == 2
        assert db.execute("SELECT count(*) FROM outbox WHERE sent=0").fetchone()[0] == 2
    print("PASS: atomic business/outbox write, rollback and idempotent payment checked")


def relay(leave_unmarked):
    producer = Producer({"bootstrap.servers": "kafka:9092", "enable.idempotence": True})
    errors = []
    with connect() as db:
        rows = db.execute("SELECT id,payload FROM outbox WHERE sent=0 ORDER BY id").fetchall()
        for ident, payload in rows:
            producer.produce(TOPIC, key=ident, value=payload, on_delivery=lambda error, _: errors.append(str(error)) if error else None)
            if producer.flush(20) or errors:
                raise RuntimeError("Kafka acknowledgement failed")
            if not leave_unmarked:
                with db:
                    db.execute("UPDATE outbox SET sent=1 WHERE id=?", (ident,))
        pending = db.execute("SELECT count(*) FROM outbox WHERE sent=0").fetchone()[0]
        assert pending == (len(rows) if leave_unmarked else 0)
    print(json.dumps({"acknowledged": len(rows), "pending": pending, "simulated_ack_before_mark_failure": leave_unmarked}))


def verify():
    consumer = Consumer({"bootstrap.servers": "kafka:9092", "group.id": "outbox-projection", "auto.offset.reset": "earliest", "enable.auto.commit": False})
    consumer.subscribe([TOPIC])
    db = sqlite3.connect("/state/outbox-projection.db")
    db.execute("CREATE TABLE IF NOT EXISTS projection (id TEXT PRIMARY KEY, amount INTEGER NOT NULL)")
    results = {"inserted": 0, "duplicate": 0, "conflict": 0}
    seen = 0
    try:
        deadline = time.monotonic() + 60
        while seen < 4 and time.monotonic() < deadline:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise RuntimeError(str(message.error()))
            results[apply_event(db, json.loads(message.value()))] += 1
            consumer.commit(message=message, asynchronous=False)
            seen += 1
        assert results == {"inserted": 2, "duplicate": 2, "conflict": 0}, results
        assert db.execute("SELECT id, amount FROM projection ORDER BY id").fetchall() == [("demo-001", 100), ("demo-002", 200)]
        with connect() as state:
            assert state.execute("SELECT count(*) FROM outbox WHERE sent=1").fetchone()[0] == 2
        print("PASS: four deliveries after simulated relay interruption produced exactly two synthetic ledger records")
    finally:
        consumer.close()
        db.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["prepare", "relay-unmarked", "relay", "verify"])
    mode = parser.parse_args().mode
    if mode == "prepare":
        prepare()
    elif mode == "verify":
        verify()
    else:
        relay(mode == "relay-unmarked")
