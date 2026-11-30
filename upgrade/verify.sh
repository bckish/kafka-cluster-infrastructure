#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
[[ -z ${DOCKER_HOST:-} || $DOCKER_HOST == unix://* ]]
[[ $(docker context inspect --format '{{.Endpoints.docker.Host}}') == unix://* ]]
project="kafka-upgrade-$(date +%s)-$$"
export LAB_KAFKA_IMAGE=apache/kafka:4.2.1@sha256:9916d60eca5d599550e2c320230808fda342124ba550bb4ac4ea8591803262a0
d(){ docker compose -p "$project" -f compose.yaml -f events/compose.yaml -f upgrade/compose.yaml "$@"; }
trap 'd down -v >/dev/null 2>&1 || true; unset LAB_KAFKA_IMAGE' EXIT
d up -d --wait kafka
d build projection
kafka(){ d exec -T kafka "/opt/kafka/bin/$1.sh" "${@:2}"; }
version(){ kafka kafka-topics --version; }
metadata(){ kafka kafka-features --bootstrap-server kafka:9092 describe | awk '/Feature: metadata.version/ {for(i=1;i<=NF;i++) if($i=="FinalizedVersionLevel:") print $(i+1)}'; }
probe(){ d run --rm -T --no-deps --entrypoint python projection /app/upgrade_probe.py "$1"; }
[[ $(version) == 4.2.1* ]]
before=$(metadata)
[[ -n $before ]]
kafka kafka-topics --bootstrap-server kafka:9092 --create --topic synthetic-upgrade --partitions 1 --replication-factor 1
probe initial
d stop kafka
export LAB_KAFKA_IMAGE=apache/kafka:4.3.2@sha256:852a0d49fc4e656b022e7f23785411802c9a088c78a7c5e39f33969de9c227a7
d up -d --wait --force-recreate kafka
[[ $(version) == 4.3.2* ]]
test "$(metadata)" = "$before"
probe before-finalize
# Finalize only after preserved data, group offsets and new broker behavior are verified.
kafka kafka-features --bootstrap-server kafka:9092 upgrade --release-version 4.3
after=$(metadata)
[[ -n $after && $after != "$before" ]]
probe after-finalize
echo "PASS: Kafka 4.2.1 → 4.3.2; metadata held at $before before validation, then finalized to $after; four records and group offsets survived"
