# Kafka Cluster Infrastructure

Independent local Kafka lab using the official Apache Kafka 4.3.2 image in KRaft mode (no ZooKeeper). The broker is reachable only inside its disposable Docker network, and its log directory is backed by a named volume. No host port or public service is exposed.

```bash
bash scripts/verify.sh
```
Verified 29 November 2026: the script created a topic, produced two synthetic checkout events, consumed them, stopped and restarted the broker, and consumed the identical events again. It uses a unique test project and removes only its test containers and volume.

This single-broker lab does not demonstrate high availability, MSK, TLS/SASL, multi-broker rolling upgrades or production durability. Those require separate validation and approved resources.
