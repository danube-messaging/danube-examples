#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
project="mqtt-demo-$$-$RANDOM"
dc() { docker compose -p "$project" -f compose.yaml "$@"; }
cloud() { dc exec -T cloud danube "$@"; }
topic=/plant-7/telemetry
cleanup() {
  result=$?
  if ((result)); then dc logs --tail 12 edge cloud >&2 || true; fi
  dc down -v --timeout 5
}
trap cleanup EXIT
trap 'exit 130' INT TERM

wait_for() {
  local deadline=$((SECONDS + 120))
  until "$@" >/dev/null 2>&1; do
    if ((SECONDS >= deadline)); then echo "Timed out: $*" >&2; return 1; fi
    sleep 1
  done
}
publish() {
  local n
  for n in $(seq "$1" "$2"); do
    dc exec -T sensor timeout 12 mosquitto_pub -h edge -V mqttv5 -q 1 \
      -t sensors/press-3/telemetry -m "{\"seq\":$n,\"temp_c\":$((20+n))}"
    echo "QoS 1 acknowledged: $n"
  done
}
peek() { cloud topic peek "$topic" --start-offset 0 --count 30; }
cloud_has() {
  local events
  events=$(peek) || return 1
  [[ $(grep -c 'offset=' <<<"$events") == "$1" ]]
}
offline() {
  local members
  members=$(docker network inspect "${project}_uplink" --format '{{range .Containers}}{{println .Name}}{{end}}')
  if [[ $members != *cloud* || $members == *edge* ]]; then
    echo 'Edge unexpectedly reconnected' >&2
    exit 1
  fi
  sleep 3
  cloud_has 3
  echo "Cloud still has 3 readings"
}

dc up -d cloud sensor
wait_for cloud broker list
cloud namespace create plant-7
dc up -d edge
edge=$(dc ps -q edge)
wait_for cloud edge status plant-7
wait_for dc exec -T sensor sh -c 'nc -w 1 edge 1883 </dev/null'
cloud edge list
cloud edge status plant-7
publish 1 3
wait_for cloud_has 3

echo "Disconnecting factory uplink"
docker network disconnect "${project}_uplink" "$edge"
publish 4 7
offline
echo "Restarting edge while offline"
docker restart -t 10 "$edge" >/dev/null
wait_for dc exec -T sensor sh -c 'nc -w 1 edge 1883 </dev/null'
publish 8 10
offline

echo "Restoring factory uplink"
docker network connect "${project}_uplink" "$edge"
wait_for cloud_has 10
echo "Cloud caught up: 10 readings"
publish 11 12
wait_for cloud_has 12
events=$(timeout 30 docker compose -p "$project" -f compose.yaml exec -T cloud danube consume \
  "$topic" -s audit --initial-position earliest --limit 12 -o jsonl)
mapfile -t rows <<<"$events"
[[ ${#rows[@]} == 12 ]] || { echo "Expected 12 events" >&2; exit 1; }
# Compare the pinned CLI's compact JSONL fields, including the escaped MQTT payload.
for i in "${!rows[@]}"; do
  row=${rows[i]}
  expected=$(printf '{"seq":%d,"temp_c":%d}' "$((i+1))" "$((i+21))")
  plain=${row//\\/}
  if [[ $plain != *"\"payload\":\"$expected\""* ||
        $row != *"\"offset\":$i,"* || $row != *"\"edge.offset\":\"$i\""* ||
        $row != *'"device_id":"press-3"'* || $row != *'"edge.node_id":"plant-7"'* ||
        $row != *'"mqtt.topic":"sensors/press-3/telemetry"'* ]]; then
    echo "Unexpected reading at offset $i: $row" >&2
    exit 1
  fi
  echo "Cloud offset $i: $expected"
done
cloud_has 12
echo "PASS: 12 ordered readings, including all 7 buffered offline, with device metadata"
