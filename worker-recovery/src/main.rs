//! One job per message: a stable job ID and a short document record.
use anyhow::{ensure, Context, Result};
use danube_client::{DanubeClient, InitialPosition, SubType};
use std::{env, fs, path::PathBuf, time::Instant};

const TOPIC: &str = "/default/documents";
const DLQ: &str = "/default/documents-dlq";
// Original records followed by the expected replay.
const RECORDS: [&str; 4] = ["101,invoice", "102,receipt", "103|contract", "103|contract"];

fn parse(record: &str, fixed: bool) -> Option<(&str, &str)> {
    record
        .split_once(',')
        .or_else(|| if fixed { record.split_once('|') } else { None })
}

#[tokio::main]
async fn main() -> Result<()> {
    let mode = env::args()
        .nth(1)
        .context("expected worker, inspect, fixed or audit")?;
    let (topic, subscription, count) = match mode.as_str() {
        "worker" => (TOPIC, "indexers", 6),
        "inspect" => (DLQ, "inspect", 1),
        "fixed" => (TOPIC, "indexers", 1),
        "audit" => (TOPIC, "audit", 4),
        _ => anyhow::bail!("unknown mode"),
    };
    let dir = PathBuf::from(env::var("DEMO_DIR")?);
    let client = DanubeClient::builder()
        .service_url(&env::var("DANUBE_ENDPOINT")?)
        .build()
        .await?;
    let mut consumer = client
        .new_consumer()
        .with_topic(topic)
        .with_consumer_name(&mode)
        .with_subscription(subscription)
        .with_subscription_type(SubType::Exclusive)
        .with_initial_position(InitialPosition::Earliest)
        .build()?;
    consumer.subscribe().await?;
    let mut stream = consumer.receive().await?;
    fs::write(dir.join(&mode), "ready")?;
    let mut attempts = [0; 3];
    let start = Instant::now();
    for index in 0..count {
        let msg = stream.recv().await.context("stream closed")?;
        let record = std::str::from_utf8(&msg.payload)?;
        let offset = msg.msg_id.topic_offset as usize;
        let attrs = &msg.attributes;
        let attempt = msg.delivery_count;
        println!(
            "{mode} +{}ms offset={offset} delivery={attempt} {record}",
            start.elapsed().as_millis()
        );
        if mode == "inspect" {
            println!("DLQ headers: {attrs:?}");
            ensure!(offset == 0 && record == RECORDS[2]);
            ensure!(
                attrs["x-original-topic"] == TOPIC
                    && attrs["x-original-subscription"] == "indexers"
            );
            ensure!(attrs["x-original-topic-offset"] == "2");
            ensure!(attrs["x-delivery-attempt"] == "3");
            ensure!(attrs["x-poison-policy"] == "dead_letter");
            ensure!(attrs["x-failure-reason"] == "unsupported delimiter");
            consumer.ack(&msg).await?;
            continue;
        }
        ensure!(RECORDS.get(offset) == Some(&record));
        if offset == 3 {
            ensure!(attrs["x-danube-replayed-from-dlq"] == DLQ);
            ensure!(attrs["x-danube-replayed-subscription"] == "indexers");
            ensure!(!attrs.contains_key("x-failure-reason"));
        }
        if mode == "audit" {
            ensure!(offset == index);
            consumer.ack(&msg).await?;
            continue;
        }
        let fixed = mode == "fixed";
        if fixed {
            ensure!(offset == 3 && attempt == 1);
        } else {
            ensure!(offset < 3);
            attempts[offset] += 1;
            ensure!(attempts[offset] == attempt);
        }
        // A simulated index outage clears on the next attempt.
        let reason = match parse(record, fixed) {
            None => "unsupported delimiter",
            Some(("102", _)) if attempt == 1 => "index unavailable",
            Some((id, kind)) => {
                // One output per job ID, even when a replay has a new offset.
                fs::write(dir.join(id), kind)?;
                consumer.ack(&msg).await?;
                println!("  ACK {id}");
                continue;
            }
        };
        println!("  NACK {reason}");
        consumer.nack(&msg, None, Some(reason.into())).await?;
    }
    if mode == "worker" {
        ensure!(attempts == [1, 2, 3], "unexpected attempts: {attempts:?}");
        // Keep the subscription active until the CLI observes the DLQ write.
        while !dir.join("parked").exists() {
            if let Ok(extra) =
                tokio::time::timeout(std::time::Duration::from_millis(100), stream.recv()).await
            {
                anyhow::bail!("unexpected delivery or disconnect: {extra:?}");
            }
        }
    }
    consumer.close().await;
    Ok(())
}
