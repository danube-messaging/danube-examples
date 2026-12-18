use anyhow::{ensure, Context, Result};
use danube_client::{DanubeClient, SubType};
use serde_json::{json, Value};
use std::time::{Duration, Instant};

#[tokio::main]
async fn main() -> Result<()> {
    let batch = std::env::args().nth(1).context("expected v1 or v2")?;
    let orders = match batch.as_str() {
        "v1" => vec![
            json!({"id":1041,"item":"monitor","qty":1}),
            json!({"id":1042,"item":"keyboard","qty":2}),
        ],
        "v2" => vec![
            json!({"id":1043,"item":"mouse","qty":3,"country":"DE"}),
            json!({"id":1044,"item":"keyboard","qty":1,"country":"FR"}),
        ],
        _ => anyhow::bail!("expected v1 or v2"),
    };
    let client = DanubeClient::builder()
        .service_url(&std::env::var("DANUBE_ENDPOINT")?)
        .build()
        .await?;
    let topic = "/default/orders";
    let name = format!("fulfillment-{batch}");
    let mut consumer = client
        .new_consumer()
        .with_topic(topic)
        .with_consumer_name(&name)
        .with_subscription(&name)
        .with_subscription_type(SubType::Exclusive)
        .build()?;
    consumer.subscribe().await?;
    let mut stream = consumer.receive().await?;

    let mut producer = client
        .new_producer()
        .with_name(&batch)
        .with_topic(topic)
        .with_reliable_dispatch()
        .with_schema_subject("orders-value")
        .build()?;
    producer.create().await?;
    for order in orders {
        let start = Instant::now();
        producer.send(serde_json::to_vec(&order)?, None).await?;
        let msg = tokio::time::timeout(Duration::from_secs(10), stream.recv())
            .await?
            .context("stream closed")?;
        let received: Value = serde_json::from_slice(&msg.payload)?;
        ensure!(received == order, "unexpected event: {received}");
        consumer.ack(&msg).await?;
        println!(
            "Fulfillment acknowledged {received} in {:?}",
            start.elapsed()
        );
    }
    Ok(())
}
