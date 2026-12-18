#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
bin=$(command -v "${DANUBE_BIN:-danube}") || { echo "Install Danube or set DANUBE_BIN" >&2; exit 1; }
cargo build --locked --target-dir target
for port in 16654 17654; do
  if (echo >/dev/tcp/127.0.0.1/"$port") 2>/dev/null; then
    echo "Demo port $port already occupied" >&2; exit 1
  fi
done
export DANUBE_ENDPOINT=http://127.0.0.1:16654
DEMO_DIR=$(mktemp -d)
export DEMO_DIR
cli=(env -i HOME="$DEMO_DIR" PATH="$PATH" DANUBE_ENDPOINT="$DANUBE_ENDPOINT" "$bin")
d() { "${cli[@]}" "$@"; }
"${cli[@]}" up standalone --listen 127.0.0.1:16654 --raft-port 17654 \
  --data-dir "$DEMO_DIR/data" >"$DEMO_DIR/broker.log" 2>&1 &
node=$!
cleanup() {
  result=$?
  if [[ -n ${worker:-} ]]; then kill "$worker" 2>/dev/null || true; wait "$worker" || true; fi
  kill "$node" 2>/dev/null || true
  wait "$node" || true
  if ((result)); then tail -8 "$DEMO_DIR/broker.log" >&2; fi
  rm -rf -- "$DEMO_DIR"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
wait_for() {
  for _ in {1..80}; do
    kill -0 "$node"
    if "$@" >/dev/null 2>&1; then return; fi
    sleep .2
  done
  echo "Timed out: $*" >&2
  return 1
}
start_worker() {
  timeout 30 target/debug/worker-recovery "$1" &
  worker=$!
  wait_for test -f "$DEMO_DIR/$1"
}
topic=/default/documents
wait_for d broker list
d topic create "$topic" --intent task_queue
# Set the policy before the subscription's dispatcher starts.
d topic subscription failure-policy set "$topic" -s indexers \
  --max-redelivery-count 2 --ack-timeout-ms 10000 \
  --base-redelivery-delay-ms 500 --max-redelivery-delay-ms 2000 \
  --backoff-strategy exponential --poison-policy dead_letter --dead-letter-topic "$topic-dlq"
d topic subscription failure-policy get "$topic" -s indexers
start_worker worker
for job in '101,invoice' '102,receipt' '103|contract'; do
  d produce "$topic" -m "$job"
done
dlq_ready() { d topic peek "$topic-dlq" --count 5 | grep -F '103|contract'; }
wait_for dlq_ready
touch "$DEMO_DIR/parked"
wait "$worker"
unset worker
test ! -e "$DEMO_DIR/103"
before=$(d topic peek "$topic-dlq" --count 5)
echo "$before"
[[ $before == *"Peeked 1 message"* ]]
timeout 15 target/debug/worker-recovery inspect
start_worker fixed
d topic dlq replay "$topic" -s indexers --start-offset 0 --max-messages 1
wait "$worker"
unset worker
timeout 15 target/debug/worker-recovery audit
after=$(d topic peek "$topic-dlq" --count 5)
[[ "$before" == "$after" ]] || { echo "DLQ record changed" >&2; exit 1; }
echo "DLQ record still present after replay"
test "$(cat "$DEMO_DIR/101")" = invoice
test "$(cat "$DEMO_DIR/102")" = receipt
test "$(cat "$DEMO_DIR/103")" = contract
echo "PASS: three outputs, two retries for 103, one replay and four source records"
