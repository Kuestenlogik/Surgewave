//! Writes lines of standard input to a topic, or the records of a topic to standard output.
//!
//! ```text
//! echo "4711<TAB>new" | cargo run --example pipe -- produce orders
//! cargo run --example pipe -- consume orders billing
//! ```
//!
//! The broker is that of the environment variable `SURGEWAVE_BOOTSTRAP`, or localhost:9092.

use surgewave::{Client, Config, Consumer, ConsumerConfig, Producer, ProducerConfig, ProducerRecord, Start};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let bootstrap = std::env::var("SURGEWAVE_BOOTSTRAP").unwrap_or_else(|_| "localhost:9092".into());
    let client = Client::connect(&bootstrap, Config::default()).await?;
    let arguments: Vec<_> = std::env::args().skip(1).collect();
    match arguments.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        ["produce", topic] => produce(&client, topic).await,
        ["consume", topic, group] => consume(&client, topic, group).await,
        _ => Err("usage: pipe produce <topic> | consume <topic> <group>".into()),
    }
}

async fn produce(client: &Client, topic: &str) -> Result<(), Box<dyn std::error::Error>> {
    let producer = Producer::new(client, ProducerConfig::default());
    let mut sent = Vec::new();
    for line in std::io::read_to_string(std::io::stdin())?.lines() {
        let (key, value) = line.split_once('\t').unwrap_or((line, ""));
        sent.push(producer.enqueue(ProducerRecord::new(topic, value.to_owned()).key(key.to_owned())).await?);
    }
    for pending in sent {
        let written = pending.await?;
        println!("{} {}", written.partition, written.offset);
    }
    Ok(())
}

async fn consume(client: &Client, topic: &str, group: &str) -> Result<(), Box<dyn std::error::Error>> {
    let mut consumer = Consumer::new(
        client,
        ConsumerConfig {
            topics: vec![topic.into()],
            group: Some(group.into()),
            start: Start::Earliest,
            ..ConsumerConfig::default()
        },
    );
    loop {
        for record in consumer.poll(500).await? {
            let [key, value] = [record.key, record.value].map(Option::unwrap_or_default);
            let (key, value) = (String::from_utf8_lossy(&key), String::from_utf8_lossy(&value));
            println!("{}\t{}\t{key}\t{value}", record.partition, record.offset);
        }
    }
}
