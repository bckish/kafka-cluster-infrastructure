# Kafka Cluster Infrastructure

Independent local Kafka lab using the official Apache Kafka 4.3.2 image in KRaft mode (no ZooKeeper). The broker is reachable only inside its disposable Docker network, and its log directory is backed by a named volume. No host port or public service is exposed.

```bash
bash scripts/verify.sh
```
Verified 29 November 2026: the script created a topic, produced two synthetic checkout events, consumed them, stopped and restarted the broker, and consumed the identical events again. It uses a unique test project and removes only its test containers and volume.

This single-broker lab does not demonstrate high availability, MSK, TLS/SASL, multi-broker rolling upgrades or production durability. Those require separate validation and approved resources.

## Synthetic event projection and replay

```bash
bash scripts/verify-events.sh
```

A non-root worker consumes real Kafka messages using pinned confluent-kafka 2.16.2 and applies a transactional SQLite projection keyed by a synthetic event ID. It stores the database in an independent named volume. The first worker run deliberately does not commit Kafka offsets after storing records, simulating replay after a lost offset commit; the second replays the same topic and commits offsets only after SQLite returns. Conflicting duplicate amounts are rejected, not overwritten. A final new event verifies continuation from the committed offset.

Verified 29 November 2026: first batch inserted two unique rows, recognized an identical duplicate and rejected a conflict; replay inserted zero rows; the next committed consumer received exactly one new event. The test repeated with a non-root worker and isolated Python environment. This demonstrates idempotent projection in a single-process synthetic lab, not exactly-once distributed processing or integration with real payments. Production retries, conflict quarantine and ledger transaction orchestration remain open.

## Transactional outbox recovery lab

This independent synthetic payment example writes a business record and durable outbox row in a single SQLite transaction. It validates idempotent requests, conflicting amounts and a deliberately failed transaction between the two writes. A separate relay acknowledges messages from Kafka before marking outbox rows sent; an injected interruption leaves acknowledged rows pending so the next relay run publishes them again. The downstream idempotent projection applies each synthetic ID only once.

```bash
bash scripts/verify-outbox.sh
```

Verified 29 November 2026: the rejected transaction left neither a business row nor an outbox row; the two valid records produced four actual Kafka deliveries across the simulated relay interruption, and the projection applied exactly two records. The broker, workers and volumes are disposable and contain synthetic records only. This demonstrates at-least-once delivery and idempotency, not distributed exactly-once processing, concurrent relay safety or an actual payment API integration.
