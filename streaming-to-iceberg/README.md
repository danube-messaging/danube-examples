# Stream orders into Apache Iceberg

Run the experiment behind [Your message broker is also writing your lakehouse](https://dev-state.com/articles/streaming-to-iceberg/). A Rust client publishes four orders to one reliable topic and checks delivery through a live subscription. DuckDB checks the Iceberg table after each pair.

## Prerequisites

Use Linux or WSL with Bash, Git, GNU coreutils, curl, tar, Docker Engine with Compose v2 or newer, and Python 3.12 with venv. The sample Rust client needs stable Rust, a C compiler and `protoc`. Docker must be reachable from the shell. Allow network access for the initial downloads.

## Get Danube

The [official Danube v0.22.0 binaries](https://github.com/danube-messaging/danube/releases/tag/v0.22.0) include Iceberg export. If you already have this release on PATH, skip to [Run](#run). Otherwise, on x86-64 Linux or WSL, download and verify the broker in a temporary directory. Use the same shell for the next step.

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

Check for `OK` and `danube 0.22.0` before continuing. The script uses `DANUBE_BIN` when set and otherwise looks for `danube` on PATH. Cargo builds only the sample client and its dependencies.

## Run

```bash
git clone https://github.com/danube-messaging/danube-examples.git
cd danube-examples
python3 -m venv .venv
source .venv/bin/activate
python3 -m pip install duckdb==2.0.1
cd streaming-to-iceberg
bash run.sh
```

The script uses local ports 16650 through 16652 for messaging, 17650 through 17652 for Raft, 18181 for the Iceberg REST fixture and 19000 for the S3 gateway. It creates a private Compose project and temporary broker directories. All data is disposable. The credentials in the example are for these local fixtures only. Shutdown can take a minute while the brokers drain.

## What to check

1. [run.sh](run.sh) starts three local brokers, configures shared storage and registers [v1](schemas/v1.json). [lakehouse.yaml](lakehouse.yaml) maps `/default/orders` to `default.orders`.
2. [The Rust client](src/main.rs) subscribes before publishing 1041 and 1042. It checks each payload and acknowledges it.
3. The script unloads the topic to seal and upload its small segment without waiting for the normal upload cycle. This changes ownership in the disposable cluster. Do not run that command against a production topic for the sake of refreshing a table.
4. [verify.py](verify.py) opens fresh DuckDB connections and polls the REST catalog and S3 data until the exact rows appear. It checks that the first table has no country column.
5. The backward check must fail for [required country](schemas/breaking.json). The script then registers [optional country](schemas/v2.json), sends orders 1043 and 1044, and moves the topic again.
6. DuckDB must see the old rows with NULL country and the new rows with DE and FR. [queries.sql](queries.sql) counts orders and sums units. The verifier checks the complete result before the script prints PASS.

```text
item, orders, units [('keyboard', 2, 3), ('mouse', 1, 3), ('monitor', 1, 1)]
PASS: live delivery, backward compatibility, Iceberg rows and SQL totals
```

A failed assertion exits nonzero. The compatibility error for the required field is expected. If no rows appear, check that the binary includes lakehouse support and inspect the reported catalog or storage error. The short polling and flush settings plus the ownership changes make this a functional test, not a latency benchmark.
