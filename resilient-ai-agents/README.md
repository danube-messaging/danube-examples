# Recover an interrupted agent task

One queue message represents a batch of 100 synthetic support documents. Worker A exits immediately after classifying document 73. Worker B receives the same unacknowledged task and either starts over or restores saved classifications and continues at 74. Danube and the Python processes are real. A deterministic keyword classifier stands in for inference, so no model, credentials or paid APIs are needed.

## Run on Linux or WSL

Use Bash, GNU coreutils, Python 3.10+ with venv and [Danube v0.22.0](https://github.com/danube-messaging/danube/releases/tag/v0.22.0). If `danube` is on PATH, skip the download. Otherwise run this in the same shell on x86-64 Linux.

```bash
release=https://github.com/danube-messaging/danube/releases/download/v0.22.0
archive=danube-v0.22.0-x86_64-unknown-linux-gnu.tar.gz
bin_dir=$(mktemp -d)
curl -fsSL "$release/$archive" -o "$bin_dir/$archive" &&
curl -fsSL "$release/checksums.txt" -o "$bin_dir/checksums.txt" &&
(cd "$bin_dir" && sha256sum --ignore-missing -c checksums.txt && tar -xzf "$archive" danube) &&
export DANUBE_BIN="$bin_dir/danube"
"$DANUBE_BIN" --version
```

Check for `OK` and `danube 0.22.0`. You can also set `DANUBE_BIN` to an existing executable's absolute path. Leave loopback ports 16653 and 17653 free.

```bash
git clone https://github.com/danube-messaging/danube-examples.git
cd danube-examples/resilient-ai-agents
python3 -m venv .venv
source .venv/bin/activate
python3 -m pip install -r requirements.txt
bash run.sh
```

[run.sh](run.sh) starts one disposable standalone broker, creates three `task_queue` topics and runs [agent.py](agent.py). It lists the research subscription and cleans up its broker and temporary files on exit. The two worker processes run sequentially. Exit code 42 from worker A is intentional. A failed check or timeout exits the script with a nonzero status.

## What to verify

| Topic | Worker A | Worker B | Total analyses |
| --- | --- | --- | ---: |
| `/default/baseline` | Classify 1–73 | Classify 1–100 | 173 |
| `/default/research` | Save each result and checkpoint through 73 | Restore 73 results and classify 74–100 | 100 |

The count covers calls to `analyze()`. Storage operations and SDK calls are excluded. Both runs extend the lease and verify offset 0, deliveries 1 and 2, and the exact sequence of document IDs per worker. The script checks that the two reports are byte-for-byte identical and all 100 labels match the fixture, with 25 documents each for billing, delivery, login and returns.

A separate check cancels root `brief-43` on `/default/subtasks` before two child messages arrive. It expects only the child for `brief-44` at offset 1 and watches for unexpected deliveries for one more second.

## Recovery boundary

The broker stays up. The checkpoint lives in dispatcher memory and references a directory shared by both local processes. The recovery run validates the checkpoint and saved IDs before continuing. A missing result or checkpoint fails this test. Use shared durable storage for separate hosts, define a fallback for missing state and make external actions idempotent.
