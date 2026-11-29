#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
project="kafka-lab-$(date +%s)-$$"
c(){ docker compose -p "$project" "$@"; }
trap 'c down -v >/dev/null 2>&1' EXIT
c up -d --wait
topic=synthetic-checkout
c exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic "$topic" --partitions 1 --replication-factor 1
printf '%s\n' '{"id":"demo-001","event":"MOCK_APPROVED"}' '{"id":"demo-002","event":"MOCK_APPROVED"}' | c exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic "$topic"
consume(){ c exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic "$topic" --from-beginning --max-messages 2 --timeout-ms 30000; }
first=$(consume)
printf '%s\n' "$first" | grep -Fx '{"id":"demo-001","event":"MOCK_APPROVED"}'
printf '%s\n' "$first" | grep -Fx '{"id":"demo-002","event":"MOCK_APPROVED"}'
c stop kafka
c up -d --wait
second=$(consume)
test "$first" = "$second"
echo 'PASS: two synthetic events persisted across broker stop/start'
