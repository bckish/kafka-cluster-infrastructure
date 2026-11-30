# Kafka Cluster Infrastructure

Independent local Kafka lab using the official Apache Kafka 4.3.2 image in KRaft mode (no ZooKeeper). The broker is reachable only inside its disposable Docker network, and its log directory is backed by a named volume. No host port or public service is exposed.

```bash
bash scripts/verify.sh
```
Verified 29 November 2026: the script created a topic, produced two synthetic checkout events, consumed them, stopped and restarted the broker, and consumed the identical events again. It uses a unique test project and removes only its test containers and volume.

This single-broker lab does not demonstrate high availability, MSK, TLS/SASL, multi-broker rolling upgrades or production durability. Those require separate validation and approved resources.

## Local KRaft broker upgrade rehearsal

```bash
bash upgrade/verify.sh
```

The test uses digest-pinned Apache Kafka 4.2.1 and 4.3.2 images with one disposable KRaft broker and one dedicated persistent volume. It creates a synthetic topic, publishes two records, consumes and synchronously commits their offsets, stops the broker and replaces its image without replacing the data volume. Before finalization the script checks that the existing metadata version remains unchanged and verifies a third record is received at the next committed offset. Only then does it finalize the 4.3 feature versions, publish and consume one additional record and replay all four through a separate group.

Verified 30 November 2026: metadata remained `4.2-IV1` after binary replacement and moved to `4.3-IV0` on explicit finalization. All four records and the original consumer group's offset continuity passed. This is a service-interrupting one-broker rehearsal, not a production rolling upgrade, HA, rollback or AWS MSK upgrade. For multi-broker environments, check supported versions, ISR/replication, controller health, compatibility, approved backups and rollback boundaries; upgrade brokers individually and finalize only after evidence and review. Metadata downgrade after finalization is not assumed safe. See [Apache Kafka 4.3 upgrade guidance](https://kafka.apache.org/43/getting-started/upgrade/).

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
## Three-broker local KRaft resilience

```bash
bash ha/verify.sh
```

The disposable internal Compose network runs three Kafka 4.3.2 combined broker/controller nodes with independent data volumes. A single-partition topic has replication factor three and minimum ISR two. The verifier waits for all three in-sync replicas and writes two synthetic messages with `acks=all`, stops the actual partition leader, verifies a different leader with two in-sync replicas, writes a third message with `acks=all` and reads all three in exact order.

Verified 30 November 2026: both runs passed, including the rerun using the non-deprecated producer command property option. This is one local broker failure, not managed MSK, independent availability zones, production authentication/TLS, controller-only architecture or a measured recovery-time guarantee. All test resources are removed. See [Kafka topic configuration](https://kafka.apache.org/43/generated/topic_config.html).
