# Offline-first MQTT telemetry

[run.sh](run.sh) cuts the Docker network between a Danube edge gateway and a standalone broker acting as the cloud. The factory network remains up. A Mosquitto CLI publisher sends 12 numbered readings from one simulated press. The final Danube CLI consumer checks their order and content.

## Run

Use Bash 4+, GNU coreutils (including `timeout`), grep and Docker Engine with Docker Compose v2 or newer on Linux or WSL. Start Docker first. The initial image pulls need internet access. You do not need a Danube SDK, a local Mosquitto broker or an installed Danube executable.

```bash
git clone https://github.com/danube-messaging/danube-examples.git
cd danube-examples/offline-first-mqtt
bash run.sh
```

[compose.yaml](compose.yaml) uses the official [Danube v0.22.0](https://github.com/danube-messaging/danube/releases/tag/v0.22.0) image for both nodes and `eclipse-mosquitto:2` for `mosquitto_pub`. The two networks are internal. No host ports are published. Each run creates a separate project and removes its containers, volumes and networks on exit. Allow time for retries after reconnecting.

## Expected observations

| Phase | Sensor sequences sent so far | Cloud records | Awaiting replication |
| --- | --- | ---: | ---: |
| Registered and online | 1–3 | 3 | 0 |
| Uplink disconnected | 1–7 | 3 | 4 |
| Edge restarted offline, then more readings | 1–10 | 3 | 7 |
| Uplink restored and backlog drained | 1–10 | 10 | 0 |
| New live traffic | 1–12 | 12 | 0 |

The pending count is inferred from successful QoS 1 publishes minus cloud records. No readings are sent during the restart itself. The test reuses the same edge volume, including its registration and log. It never disconnects the host network.

## How the checks work

1. The script creates the `plant-7` namespace, waits for registration and checks `danube edge list` and `danube edge status plant-7`. The [mapping](mapping.yaml) captures `press-3` from `sensors/press-3/telemetry` and forwards readings to `/plant-7/telemetry`.
2. After each offline batch it checks that Docker has detached the edge from the uplink, then runs `danube topic peek` from the cloud container. The cloud must still hold only three readings.
3. On reconnect the script waits for all ten readings before publishing 11 and 12. It uses a fresh subscription with `--initial-position earliest --limit 12 -o jsonl` to validate actual consumer delivery.
4. The script checks sequence numbers, temperatures, both sets of offsets and the original MQTT topic, device and edge IDs. The two offset ranges match because this run uses one device and a new topic on each side.

```text
Cloud offset 0: {"seq":1,"temp_c":21}
...
Cloud offset 11: {"seq":12,"temp_c":32}
PASS: 12 ordered readings, including all 7 buffered offline, with device metadata
```

A failed check exits nonzero. The script follows the MQTT mapping and fleet checks in the [edge integration workflow](https://github.com/danube-messaging/danube/blob/v0.22.0/.github/workflows/edge-replication-e2e.yml). For production disk sizing, TLS and authentication see [Running Edges](https://danube-messaging.com/edge/operations/).
