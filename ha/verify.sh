#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
[[ -z ${DOCKER_HOST:-} || $DOCKER_HOST == unix://* ]]
[[ $(docker context inspect --format '{{.Endpoints.docker.Host}}') == unix://* ]]
project="kafka-ha-$(date +%s)-$$"
d(){ docker compose -p "$project" "$@"; }
trap 'd down --volumes --remove-orphans' EXIT
topic=synthetic
broker=kafka1
bootstrap=kafka1:9092,kafka2:9092,kafka3:9092
cli(){ local tool=$1; shift; d exec -T "$broker" "/opt/kafka/bin/$tool.sh" --bootstrap-server "$bootstrap" "$@"; }
describe(){ cli kafka-topics --describe --topic "$topic"; }
wait_isr(){
  local count=$1 line ids
  for _ in $(seq 1 60); do
    line=$(describe 2>/dev/null | awk '/Partition: 0/{print; exit}' || true)
    ids=$(printf '%s\n' "$line" | sed -n 's/.*Isr: \([0-9,]*\).*/\1/p')
    if [[ -n $ids && $(printf '%s' "$ids" | awk -F, '{print NF}') == "$count" ]]; then return; fi
    sleep 2
  done
  echo "ISR did not reach $count" >&2; return 1
}
d up -d
for _ in $(seq 1 60); do
  if cli kafka-topics --list >/dev/null 2>&1; then break; fi; sleep 2
done
cli kafka-topics --create --topic "$topic" --partitions 1 --replication-factor 3 --config min.insync.replicas=2
wait_isr 3
printf 'first\nsecond\n' | cli kafka-console-producer --topic "$topic" --command-property acks=all --command-property delivery.timeout.ms=30000 --command-property request.timeout.ms=10000
leader=$(describe | awk '/Partition: 0/{for(i=1;i<=NF;i++) if($i=="Leader:") print $(i+1)}')
[[ $leader =~ ^[123]$ ]]
d stop "kafka$leader"
test -z "$(d ps --status running -q "kafka$leader")"
bootstrap=""
for id in 1 2 3; do
  if [[ $id != "$leader" ]]; then broker="kafka$id"; bootstrap="${bootstrap:+$bootstrap,}kafka$id:9092"; fi
done
wait_isr 2
new_leader=$(describe | awk '/Partition: 0/{for(i=1;i<=NF;i++) if($i=="Leader:") print $(i+1)}')
[[ $new_leader =~ ^[123]$ && $new_leader != "$leader" ]]
printf 'after-election\n' | cli kafka-console-producer --topic "$topic" --command-property acks=all --command-property delivery.timeout.ms=30000 --command-property request.timeout.ms=10000
actual=$(cli kafka-console-consumer --topic "$topic" --from-beginning --max-messages 3 --timeout-ms 30000)
test "$actual" = "$(printf 'first\nsecond\nafter-election')"
echo 'PASS: 3-broker Kafka KRaft cluster, RF=3/min ISR=2, leader election and exact ordered records after one broker stops'
