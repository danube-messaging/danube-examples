#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
bin=$(command -v "${DANUBE_BIN:-danube}") || { echo "Install Danube or set DANUBE_BIN" >&2; exit 1; }
for port in 16653 17653; do
  if (echo >/dev/tcp/127.0.0.1/"$port") 2>/dev/null; then
    echo "Demo port $port already occupied" >&2; exit 1
  fi
done
work=$(mktemp -d)
export DANUBE_ENDPOINT=http://127.0.0.1:16653
broker=(env -i PATH="$PATH" HOME="$work" DANUBE_ENDPOINT="$DANUBE_ENDPOINT" "$bin")
"${broker[@]}" up standalone --listen 127.0.0.1:16653 --raft-port 17653 \
  --data-dir "$work/data" >"$work/broker.log" 2>&1 &
node=$!
cleanup() {
  result=$?
  kill "$node" 2>/dev/null || true
  wait "$node" || true
  if ((result)); then tail -10 "$work/broker.log" >&2; fi
  rm -rf -- "$work"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
for _ in {1..60}; do
  kill -0 "$node"
  if "${broker[@]}" namespace topics default >/dev/null 2>&1; then break; fi
  sleep .25
done
kill -0 "$node"
for topic in baseline research subtasks; do
  "${broker[@]}" topic create "/default/$topic" --intent task_queue
done
timeout 100 python3 -u agent.py "$work"
"${broker[@]}" topic subscription list /default/research
echo "PASS: worker recovery, tool counts, final report and cancellation"
