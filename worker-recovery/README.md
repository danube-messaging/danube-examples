# Retries, dead letters and a one-record replay

A Rust indexer processes three small document records. The Danube CLI configures the failure policy, publishes the jobs, inspects the dead-letter topic and replays one record after a parser fix. All messaging is real. The first receipt failure simulates an unavailable service. The contract fails because the original parser only understands commas.

## Prerequisites

Use Linux or WSL with Bash, GNU coreutils, grep, a recent stable Rust toolchain, a C compiler and protoc. Leave loopback ports 16654 and 17654 free. Cargo downloads dependencies on the first run.

Use [Danube v0.22.0](https://github.com/danube-messaging/danube/releases/tag/v0.22.0) on PATH or set `DANUBE_BIN` to its absolute path. To download it on x86-64 Linux, run this in the same shell and check for `OK` and `danube 0.22.0`.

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

## Run

```bash
git clone https://github.com/danube-messaging/danube-examples.git
cd danube-examples/worker-recovery
bash run.sh
```

[run.sh](run.sh) builds the pinned client and starts its own temporary broker. It creates `/default/documents` with the `task_queue` intent and sets a policy for `indexers` **before subscribing**. On v0.22.0 an already running dispatcher continued to use its earlier retry settings in our test even though the CLI showed the updated values.

The worker passes no explicit retry delay to `nack`. The subscription uses two redeliveries, exponential backoff, a 500 ms base, a 2 s cap and a 10 s acknowledgement timeout. Actual delivery times depend on scheduling. The script waits for the DLQ record before stopping the original worker.

| Job | Source offset | Expected outcome |
| --- | ---: | --- |
| 101 (invoice) | 0 | ACK on delivery 1 |
| 102 (receipt) | 1 | NACK once, then ACK on delivery 2 |
| 103 (contract) | 2 | Three NACKs, then DLQ offset 0 |
| 103 (replay) | 3 | ACK on delivery 1 with the repaired parser |

## Verify recovery

[The Rust program](src/main.rs) runs in four modes. The original worker verifies delivery counts. The inspector reads the DLQ and verifies the source, original offset, subscription, attempt count and final failure reason. The fixed worker accepts both delimiters and checks the replay headers. An independent audit subscription reads all four source records from the beginning.

The CLI checks that the original DLQ entry remains visible after replay. The script checks three output files keyed by job ID, prints the line below and removes the temporary broker and files. Any failed assertion or timeout exits nonzero.

```text
PASS: three outputs, two retries for 103, one replay and four source records
```

The example uses a fresh DLQ with one entry. In a shared environment, inspect the target offset and subscription before replaying. Replaying the same entry again may repeat downstream effects. Use a stable application key when writing results.
