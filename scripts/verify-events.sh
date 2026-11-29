#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
project="kafka-projection-$(date +%s)-$$"
d(){ docker compose -f compose.yaml -f events/compose.yaml --project-name "$project" "$@"; }
trap 'd down -v >/dev/null 2>&1 || true' EXIT
d up -d --wait kafka
d exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --topic synthetic-projection --partitions 1 --replication-factor 1
d build projection
d run --rm -T --no-deps projection first
d run --rm -T --no-deps projection consume --count 4 --expected 2 1 1
d run --rm -T --no-deps projection consume --count 4 --commit --expected 0 3 1
d run --rm -T --no-deps projection last
d run --rm -T --no-deps projection consume --count 1 --commit --expected 1 0 0
echo 'PASS: replay did not double-apply synthetic events; conflicting duplicate rejected and committed offsets resumed at next event'
