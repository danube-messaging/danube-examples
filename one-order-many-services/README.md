# One order, many services

Publish six order IDs once each. On `/shop/orders`, two Exclusive subscriptions each have one active consumer and one Shared subscription has three workers. On `/shop/status`, a Key-Shared subscription keeps updates for each order in sequence.

## Run

Use Linux or WSL with Bash 4+, GNU coreutils, sed and grep. No SDK, Docker or external service is required. The CLI consumers stand in for services. They print and acknowledge events without processing payments or sending email.

Use the [Danube v0.22.0 release](https://github.com/danube-messaging/danube/releases/tag/v0.22.0) on PATH or set `DANUBE_BIN` to an absolute path. To download on x86-64 Linux, use the same shell for both blocks and confirm `OK` and `danube 0.22.0`.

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

```bash
git clone https://github.com/danube-messaging/danube-examples.git
cd danube-examples/one-order-many-services
bash run.sh
```

[run.sh](run.sh) uses a fresh standalone broker on loopback ports 16655 and 17655. Each reader has a positive message limit and a 35-second timeout. The script cleans up its own processes and temporary data on exit. A timeout or failed check exits nonzero.

## What to look for

| Subscription (`-s`) | Type (`-t`) | Consumer (`-n`) | Example payloads |
| --- | --- | --- | --- |
| payments | exclusive | pay-app | 101 102 103 104 105 106 |
| notifications | exclusive | email-a | 101 102 |
| notifications | exclusive | email-b, after email-a exits | 103 104 105 106 |
| inventory | shared | stock-a | 101 104 |
| inventory | shared | stock-b | 102 105 |
| inventory | shared | stock-c | 103 106 |

Each subscription has its own progress. All three inventory workers use the same subscription name. Each CLI reader stops at two deliveries. The script checks the combined order IDs and counts. Shared delivery does not promise a particular assignment or equal load. The example verifies a clean run, not exactly-once processing under failures.

The notifications reader exits after acknowledging 102. Only after payments and inventory have finished does email-b reconnect to the same subscription. The script uses `--initial-position earliest` to avoid startup races for new subscriptions. On an existing subscription, Danube resumes from its saved position.

On `/shop/status`, two Key-Shared consumers use explicit key filters on the same `tracking` subscription. The first subscription is established before the second reader starts. The CLI interleaves events for both orders and checks the routing keys and each reader's sequence.

```text
status-a: 101-placed 101-paid 101-shipped
status-b: 102-placed 102-paid 102-shipped
PASS: two Exclusive subscriptions, one Shared with three workers, four caught-up notifications and two Key-Shared histories
```

See [subscriptions](https://danube-messaging.com/concepts/subscriptions/) and [Key-Shared routing](https://danube-messaging.com/client-libraries/key-shared/) for the full behavior.
