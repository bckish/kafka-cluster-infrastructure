#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
project="kafka-outbox-$(date +%s)-$$"
d(){ docker compose -f compose.yaml -f events/compose.yaml --project-name "$project" "$@"; }
trap 'd down -v >/dev/null 2>&1 || true' EXIT
d up -d --wait kafka
d exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic synthetic-outbox --partitions 1 --replication-factor 1
d build projection
run(){ d run --rm -T --no-deps --entrypoint python projection outbox.py "$1"; }
run prepare
run relay-unmarked
run relay
run verify
