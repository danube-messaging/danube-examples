"""Real Danube deliveries, deterministic local tools. No model or API key needed."""
import asyncio
import base64
import json
import os
import sys
from pathlib import Path

from danube import DanubeClientBuilder, SubType

ENDPOINT = os.environ["DANUBE_ENDPOINT"]
WORK = Path(sys.argv[1])
TASK = b"brief-42"
ROOT = "x-danube-root-msg-id"
CHECKPOINT = "x-danube-checkpoint-b64"
COUNT = 100
CRASH_AFTER = 73


def check(ok, detail):
    if not ok:
        raise RuntimeError(detail)


def analyze(document):
    """Local stand-in for an inference call over a support transcript."""
    for label in ("billing", "delivery", "login", "returns"):
        if label in document.lower():
            return label
    raise ValueError(document)


def resume(folder, encoded):
    check(encoded, "missing checkpoint on redelivery")
    state = json.loads(base64.b64decode(encoded, validate=True))
    check(state == {"done": CRASH_AFTER, "results": "brief-42"}, state)
    results = []
    for number in range(1, state["done"] + 1):
        row = json.loads((folder / state["results"] / f"{number}.json").read_text())
        check(row["id"] == number, "wrong saved document")
        results.append(row)
    print(f"  restored {len(results)} classifications, starting at {len(results) + 1}")
    return results


async def subscribe(client, topic, name):
    consumer = (
        client.new_consumer()
        .with_topic(topic)
        .with_consumer_name(name)
        .with_subscription("workers")
        .with_subscription_type(SubType.SHARED)
        .build()
    )
    await consumer.subscribe()
    return consumer, await consumer.receive()


async def publisher(client, topic):
    producer = (
        client.new_producer()
        .with_name("planner")
        .with_topic(topic)
        .with_reliable_dispatch()
        .build()
    )
    await producer.create()
    return producer


async def worker(case, name):
    topic = "/default/" + case
    folder = WORK / case
    async with await DanubeClientBuilder().service_url(ENDPOINT).build() as client:
        consumer, queue = await subscribe(client, topic, name)
        if name == "A":
            producer = await publisher(client, topic)
            await producer.send(TASK)
            await producer.close()

        msg = await asyncio.wait_for(queue.get(), 35)
        check(msg.payload == TASK and msg.msg_id.topic_offset == 0, "wrong task")
        attempt = msg.delivery_count
        check(attempt == (1 if name == "A" else 2), f"unexpected attempt {attempt}")
        encoded = msg.attributes.get(CHECKPOINT)
        print(f"{case}: worker {name}, offset 0, delivery {attempt}")
        results = []
        if name == "B" and case == "research":
            results = resume(folder, encoded)
        else:
            check(not encoded, "unexpected checkpoint")

        if name == "A":
            lease = await consumer.extend_lease(msg, 5_000)
            check(lease.success and lease.new_deadline_ms > 0, "lease extension failed")
        documents = json.loads((WORK / "documents.json").read_text())
        for number in range(len(results) + 1, COUNT + 1):
            row = {"id": number, "label": analyze(documents[number - 1])}
            results.append(row)
            with (folder / "calls").open("a") as log:
                print(name, number, file=log)
            if case == "research":
                path = folder / "brief-42" / f"{number}.json"
                path.write_text(json.dumps(row))
                state = json.dumps({"done": number, "results": "brief-42"}).encode()
                reply = await consumer.report_progress(msg, state, extension_ms=5_000)
                check(reply.accepted, "checkpoint rejected")
            if name == "A" and number == CRASH_AFTER:
                print(f"  crashing after document {number} before ACK", flush=True)
                os._exit(42)  # Deliberately skip ACK, NACK and client cleanup.

        (folder / "report.json").write_text(json.dumps(results))
        await consumer.ack(msg)
        await consumer.close()


async def recovery(case):
    folder = WORK / case
    (folder / "brief-42").mkdir(parents=True)
    for name in ("A", "B"):
        proc = await asyncio.create_subprocess_exec(
            sys.executable, "-u", __file__, str(WORK), case, name
        )
        status = await proc.wait()
        check(status == (42 if name == "A" else 0), f"worker {name} exited {status}")
    calls = (folder / "calls").read_text().splitlines()
    start = 1 if case == "baseline" else CRASH_AFTER + 1
    expected = [f"A {i}" for i in range(1, CRASH_AFTER + 1)]
    expected += [f"B {i}" for i in range(start, COUNT + 1)]
    check(calls == expected, "unexpected analysis sequence")
    print(f"  A: 1-{CRASH_AFTER}, B: {start}-{COUNT}, total analyses: {len(calls)}")
    return (folder / "report.json").read_bytes()


async def cancel():
    topic = "/default/subtasks"
    async with await DanubeClientBuilder().service_url(ENDPOINT).build() as client:
        consumer, queue = await subscribe(client, topic, "delegate")
        producer = await publisher(client, topic)
        reply = await consumer.cancel_task_tree(topic, "brief-43", reason="withdrawn")
        check(reply.cancelled, "cancellation rejected")
        await producer.send(b"withdrawn", {ROOT: "brief-43"})
        await producer.send(b"keep", {ROOT: "brief-44"})
        msg = await asyncio.wait_for(queue.get(), 10)
        check(msg.payload == b"keep" and msg.attributes[ROOT] == "brief-44", "wrong root")
        check(msg.msg_id.topic_offset == 1, "expected the second child")
        await consumer.ack(msg)
        try:
            unexpected = await asyncio.wait_for(queue.get(), 1)
        except asyncio.TimeoutError:
            pass
        else:
            raise RuntimeError(f"unexpected delivery: {unexpected.payload}")
        print("Cancellation: brief-43 skipped, brief-44 delivered")
        await producer.close()
        await consumer.close()


async def main():
    if len(sys.argv) == 4:
        await worker(sys.argv[2], sys.argv[3])
    else:
        labels = ["billing", "delivery", "login", "returns"] * 25
        documents = [f"Case {i}: Please help with my {label} issue."
                     for i, label in enumerate(labels, 1)]
        (WORK / "documents.json").write_text(json.dumps(documents))
        baseline = await recovery("baseline")
        recovered = await recovery("research")
        check(baseline == recovered, "report mismatch")
        expected = [{"id": i, "label": label} for i, label in enumerate(labels, 1)]
        check(json.loads(recovered) == expected, "incorrect classifications")
        print("Identical reports: 100 documents, 25 per category")
        await cancel()


if __name__ == "__main__":
    asyncio.run(main())
