# Branch an order stream and test a pricing fix

Order 103 costs exactly $100. The original discount rule checks `> 100`. The corrected rule checks `>= 100`. Run both rules against the same events without calling checkout or billing.

## Run

Use Bash on Linux or WSL with Go 1.24+ and the Danube CLI on PATH (tested with Danube 0.22.0). The first build may download Go modules. Leave local ports 16650 and 17650 free.

```bash
git clone https://github.com/danube-messaging/danube-examples.git
cd danube-examples/branching-event-streams
bash run.sh
```

For a local build, set `DANUBE_BIN` to the absolute path of the executable. The script starts its own standalone broker in a temporary directory, stops it and removes the demo data on exit.

## Expected result

```text
orders: 101 102 103 104 105 106
replay: 101 102 103 ($100 -> $90) 900
PASS: inclusive branch, independent writes and pricing fix
```

[run.sh](run.sh) publishes orders 101 through 105, then runs the following command on the temporary broker.

```bash
danube topic branch /default/orders /default/replay --at-offset 2
```

Offset 2 includes order 103. The script adds order 106 to the source and synthetic order 900 to the branch. [main.go](main.go) reads both topics from the earliest position, checks the order IDs and offsets, and compares prices on the branch. Only order 103 changes. A failed check exits nonzero.

The [interactive article](https://dev-state.com/articles/branching-event-streams/) shows the same run at offset 2 with one live and one test order added.
