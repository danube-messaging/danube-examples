#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
bin=$(command -v "${DANUBE_BIN:-danube}") || { echo 'Set DANUBE_BIN or install danube' >&2; exit 1; }
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
go build -o "$work/check" .
if (echo >/dev/tcp/127.0.0.1/16650) 2>/dev/null; then
  echo 'Port 16650 is busy. The example needs its own node.' >&2
  exit 1
fi

# Keep saved CLI contexts and external broker settings out of the demo.
demo() { env -i PATH="$PATH" HOME="$work" DANUBE_ENDPOINT=http://127.0.0.1:16650 "$bin" "$@"; }
env -i PATH="$PATH" HOME="$work" "$bin" up standalone --listen 127.0.0.1:16650 \
  --raft-port 17650 --data-dir "$work/data" >"$work/node.log" 2>&1 &
node=$!
cleanup() {
  result=$?
  kill "$node" 2>/dev/null || true
  wait "$node" || true
  if ((result)); then tail -30 "$work/node.log" >&2; fi
  rm -rf -- "$work"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
ready=false
for _ in {1..60}; do
  kill -0 "$node" || exit 1
  if demo namespace topics default >/dev/null 2>&1; then ready=true; break; fi
  sleep .25
done
if [[ $ready != true ]]; then echo 'Broker failed to start' >&2; exit 1; fi
kill -0 "$node"
demo topic create /default/orders --intent event_stream
order() { demo produce "/default/$1" -m "{\"id\":$2,\"dollars\":$3}" >/dev/null; }
order orders 101 80
order orders 102 120
order orders 103 100
order orders 104 60
order orders 105 150
demo topic branch /default/orders /default/replay --at-offset 2
order orders 106 75
order replay 900 101
"$work/check"
