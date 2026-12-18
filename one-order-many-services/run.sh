#!/usr/bin/env bash
# Each CLI process stands in for a service. All data belongs to this run.
set -euo pipefail
bin=$(command -v "${DANUBE_BIN:-danube}") || { echo "Install Danube or set DANUBE_BIN" >&2; exit 1; }
for port in 16655 17655; do
  if (echo >/dev/tcp/127.0.0.1/"$port") 2>/dev/null; then
    echo "Demo port $port already occupied" >&2; exit 1
  fi
done
work=$(mktemp -d)
cli=(env -i HOME="$work" PATH="$PATH" DANUBE_ENDPOINT=http://127.0.0.1:16655 "$bin")
d() { "${cli[@]}" "$@"; }
"${cli[@]}" up standalone --listen 127.0.0.1:16655 --raft-port 17655 \
  --data-dir "$work/data" >"$work/broker.log" 2>&1 &
node=$!
declare -A readers=()
cleanup() {
  result=$?
  for pid in "${readers[@]}"; do kill "$pid" 2>/dev/null || true; done
  kill "$node" 2>/dev/null || true
  wait || true
  if ((result)); then tail -n 8 "$work"/*.jsonl "$work"/*.err >&2 || true; fi
  rm -rf -- "$work"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
wait_for() {
  for _ in {1..100}; do
    kill -0 "$node"
    if "$@" >/dev/null 2>&1; then return; fi
    sleep .1
  done
  echo "Timed out: $*" >&2
  return 1
}
start() {
  local name=$1 sub=$2 count=$3
  shift 3
  timeout 35 "${cli[@]}" consume "$topic" -s "$sub" -n "$name" --limit "$count" \
    --initial-position earliest -o jsonl "$@" >"$work/$name.jsonl" 2>"$work/$name.err" &
  readers[$name]=$!
}
finish() {
  local name
  for name in "$@"; do
    wait "${readers[$name]}"
    unset 'readers[$name]'
    if grep -Fq 'Failed to acknowledge' "$work/$name.err"; then return 1; fi
  done
}
payloads() { sed -n 's/.*"payload":"\([^"]*\)".*/\1/p' "$work/$1.jsonl"; }
expect() {
  local got
  got=$(payloads "$1" | paste -sd ' ' -)
  echo "$1: $got"
  [[ "$got" == "$2" ]] || { echo "Expected $2" >&2; exit 1; }
}
subscribed() { d topic subscription list "$topic" | grep -Fq "\"$1\""; }
wait_for d broker list
d namespace create shop
topic=/shop/orders
d topic create "$topic" --intent event_stream
start stock-a inventory 2 -t shared
wait_for subscribed inventory
start stock-b inventory 2 -t shared
start stock-c inventory 2 -t shared
start pay-app payments 6 -t exclusive
start email-a notifications 2 -t exclusive
for sub in payments notifications; do wait_for subscribed "$sub"; done
d topic subscription list "$topic"
sleep 1
for id in 101 102; do d produce "$topic" -m "$id"; done
finish email-a
expect email-a "101 102"
echo "Notifications offline. Payments and inventory continue."
for id in 103 104 105 106; do d produce "$topic" -m "$id"; done
finish pay-app stock-a stock-b stock-c
expect pay-app "101 102 103 104 105 106"
for name in stock-a stock-b stock-c; do
  [[ $(wc -l <"$work/$name.jsonl") -eq 2 ]]
  echo "$name: $(payloads "$name" | paste -sd ' ' -)"
done
inventory=$({ payloads stock-a; payloads stock-b; payloads stock-c; } | sort -n | paste -sd ' ' -)
[[ $inventory == "101 102 103 104 105 106" ]] || { echo "Incorrect inventory coverage" >&2; exit 1; }
echo "Resuming notifications with the original subscription"
start email-b notifications 4 -t exclusive
finish email-b
expect email-b "103 104 105 106"

topic=/shop/status
d topic create "$topic" --intent event_stream
start status-a tracking 3 -t key-shared --key-filter order-101
# Establish the new subscription before attaching its second consumer.
wait_for subscribed tracking
start status-b tracking 3 -t key-shared --key-filter order-102
sleep 1
for state in placed paid shipped; do
  for id in 101 102; do
    d produce "$topic" --key "order-$id" -m "$id-$state"
  done
done
finish status-a status-b
expect status-a "101-placed 101-paid 101-shipped"
expect status-b "102-placed 102-paid 102-shipped"
[[ $(grep -Fc '"routing_key":"order-101"' "$work/status-a.jsonl") -eq 3 ]]
[[ $(grep -Fc '"routing_key":"order-102"' "$work/status-b.jsonl") -eq 3 ]]
echo "PASS: two Exclusive subscriptions, one Shared with three workers, four caught-up notifications and two Key-Shared histories"
