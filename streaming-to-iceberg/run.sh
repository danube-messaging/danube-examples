#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
bin=$(command -v "${DANUBE_BIN:-danube}") || { echo "Set DANUBE_BIN" >&2; exit 1; }
cargo build --locked --target-dir target
python3 -c 'import duckdb; duckdb.sql("INSTALL iceberg; INSTALL httpfs; LOAD iceberg; LOAD httpfs")'
for port in 16650 16651 16652 17650 17651 17652 18181 19000; do
  if (echo >/dev/tcp/127.0.0.1/"$port") 2>/dev/null; then
    echo "Port $port already occupied" >&2; exit 1
  fi
done
work=$(mktemp -d)
compose=(docker compose -p "orders-$$" -f compose.yaml)
pids=()
cleanup() {
  result=$?
  set +e
  for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null; done
  if ((result)); then
    grep -hiE 'error|warn' "$work"/*.log | tail -15 >&2
  fi
  wait
  "${compose[@]}" down -v
  rm -rf -- "$work"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
wait_for() {
  for _ in {1..60}; do
    if "$@" >/dev/null 2>&1; then return; fi
    sleep 1
  done
  echo "Timed out: $*" >&2
  return 1
}
"${compose[@]}" up -d
wait_for curl -fsS http://127.0.0.1:18181/v1/config

export DANUBE_ENDPOINT=http://127.0.0.1:16650
d() { env -i PATH="$PATH" HOME="$work" DANUBE_ENDPOINT="$DANUBE_ENDPOINT" "$bin" "$@"; }
for i in 0 1 2; do
  env -i PATH="$PATH" HOME="$work" RUST_LOG=warn,danube_iceberg=info "$bin" up cluster \
    --listen "127.0.0.1:$((16650+i))" --raft-port "$((17650+i))" \
    --data-dir "$work/$i" --seed-nodes 127.0.0.1:17650,127.0.0.1:17651,127.0.0.1:17652 \
    >"$work/$i.log" 2>&1 &
  pids+=("$!")
done
ready() {
  d broker list --output json | python3 -c 'import json,sys; sys.exit(len(json.load(sys.stdin)) != 3)'
}
wait_for ready
for id in $(d broker list --output json | python3 -c 'import json,sys
for b in json.load(sys.stdin):
    if b["broker_status"] != "active": print(b["broker_id"])'); do
  d broker activate --broker-id "$id" --reason demo
done
d cluster storage object-store --backend s3 --root s3://danube/segments \
  --option endpoint=http://127.0.0.1:19000 --option region=us-east-1 \
  --option access_key=lakehouse --option secret_key=lakehouse-secret
d schema register orders-value --schema-type json_schema --file schemas/v1.json
d apply -f lakehouse.yaml

batch() {
  local start=$SECONDS
  timeout 45 target/debug/streaming-to-iceberg "$1"
  # A planned ownership move seals even a tiny segment in this disposable cluster.
  d topic unload /default/orders
  python3 verify.py "$1"
  echo "$1 verified after $((SECONDS-start)) seconds including the topic move"
  d cluster lakehouse status
}
batch v1
if d schema check orders-value --schema-type json_schema --mode backward --file schemas/breaking.json >"$work/check" 2>&1; then
  echo "Expected a compatibility failure" >&2; exit 1
fi
cat "$work/check"
grep -q "field 'country' is required" "$work/check"
d schema check orders-value --schema-type json_schema --mode backward --file schemas/v2.json
d schema register orders-value --schema-type json_schema --file schemas/v2.json
batch v2
echo "PASS: live delivery, backward compatibility, Iceberg rows and SQL totals"
