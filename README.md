# Danube examples

Runnable companions to [Danube in Action](https://dev-state.com/articles/).

| Example | What it verifies | Tools |
| --- | --- | --- |
| [One order, many services](one-order-many-services/) | Start here for fan-out, shared inventory workers, notification catch-up and per-order sequencing | Danube CLI, Bash |
| [Branching event streams](branching-event-streams/) | Replay a pricing bug and check independent writes on two topics | Danube CLI, Go, Bash |
| [Streaming to Iceberg](streaming-to-iceberg/) | Check live deliveries, evolve a JSON schema and query the resulting Iceberg table | Rust, Danube, Docker Compose, DuckDB |
| [AI agent recovery](resilient-ai-agents/) | Crash a Python worker and compare redelivery with and without a checkpoint | Python, Danube CLI |
| [Offline-first MQTT](offline-first-mqtt/) | Disconnect the uplink, restart the edge offline and verify every reading after recovery | Docker Compose, Bash, Mosquitto and Danube CLIs |
| [Worker recovery](worker-recovery/) | Compare transient retries with dead-letter routing, repair and bounded replay | Rust, Danube CLI |
