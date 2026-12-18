# Danube examples

Make each example easy to reproduce from a fresh checkout. A reader should be able to run it without an AI agent, installed skills or an MCP connection.

## Get the broker

- Prefer the executable from [Danube Releases](https://github.com/danube-messaging/danube/releases). Pin the tested version, link to that release and identify the correct OS and architecture. Show how to verify the archive against the published checksums before extraction and confirm the version with `danube --version`.
- Support an existing installation on PATH or an absolute `DANUBE_BIN` override. See the [Iceberg example](streaming-to-iceberg/README.md#get-danube) for a tested Linux download. The official v0.22.0 binaries include lakehouse support.
- Ask readers to compile Danube only when the example requires functionality unavailable in a release. Explain why and pin the source revision. List any tools needed to build an SDK example separately.

## Choose the simplest way to demonstrate the feature

- Start with `danube produce` and `danube consume` when the goal is to observe routing, replay, fan-out or delivery. A CLI-only example is sufficient when it demonstrates the behavior. Use a positive `--limit`, a timeout and `-o jsonl` for scripted reads. Subscribe before publishing for live delivery. For retained history, use a fresh subscription with `--initial-position earliest` on a reliable topic.
- Use an SDK when application logic matters, such as explicit acknowledgements, checkpoints or comparing two pricing rules. Choose Rust, Go or Python. Avoid Java. Keep setup and inspection in the CLI where practical.
- Use admin commands to verify broker state. For example, `danube topic peek` checks stored offsets and payloads, `danube topic subscription list` shows subscriptions, `danube schema check` checks compatibility and `danube cluster lakehouse status` reports export progress. Confirm flags with the pinned binary's `--help`. Prefer structured output where available.
- Match each check to the claim. Stored messages alone do not prove consumer delivery. For Iceberg, check the exported offsets and query the actual rows. Assert expected values and exit nonzero on failure.

## Install Danube skills for agent work

Check which skills are already available. To install missing ones with the Skills CLI, run the following and select your agent and the skills needed for the task.

```bash
npx skills add danube-messaging/danube-agent-skills
```

Alternatively, read the [skills repository](https://github.com/danube-messaging/danube-agent-skills) directly. In this workspace it lives at `../danube-agent-skills/` relative to this repository. For a separate checkout, run `git clone https://github.com/danube-messaging/danube-agent-skills.git` alongside this repository.

Read the relevant `skills/<name>/SKILL.md` before using it.

| Skill | When to use it |
| --- | --- |
| `danube-bootstrap` | Starting standalone, cluster or edge nodes, configuring TLS or connecting MCP |
| `danube-messaging` | Publishing and consuming messages with the CLI |
| `danube-sdk` | Implementing a client or worker. Read only the chosen language file under `skills/danube-sdk/references/`. |

When Danube MCP is connected, use it for interactive inspection and diagnostics. Keep the equivalent CLI checks in runnable scripts so readers can repeat them.

## Verify every article

Read the example README, format changed code and run the complete example each time you write or revise its article. Use isolated brokers, temporary data and test services. Clean up only the resources created by the run. Check exit codes, report failed assertions and identify any steps you could not verify.

Match event IDs, observed results and diagrams in Dev State to the tested example. Keep the complete setup and verification here and link to Danube Docs for general reference material.
