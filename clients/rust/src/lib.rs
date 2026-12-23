//! A client of Surgewave brokers over their native protocol, on tokio.
//!
//! ```no_run
//! # async fn example() -> surgewave::Result<()> {
//! use surgewave::{Client, Config, Consumer, ConsumerConfig, Producer, ProducerConfig, ProducerRecord, Start};
//!
//! let client = Client::connect("localhost:9092", Config::default()).await?;
//!
//! let producer = Producer::new(&client, ProducerConfig::default());
//! let written = producer.send(ProducerRecord::new("orders", "new").key("4711")).await?;
//! println!("{}-{} at {}", written.topic, written.partition, written.offset);
//!
//! let mut consumer = Consumer::new(&client, ConsumerConfig {
//!     topics: vec!["orders".into()],
//!     group: Some("billing".into()),
//!     start: Start::Earliest,
//!     ..ConsumerConfig::default()
//! });
//! for record in consumer.poll(500).await? {
//!     println!("{:?}", record.value);
//! }
//! consumer.close().await
//! # }
//! ```
//!
//! What is read is not copied: the key, the value and the header values of a [`Record`] are parts of the frame they
//! came in, which lives as long as one of them does.

mod client;
mod connection;
mod consumer;
mod error;
mod group;
mod producer;
mod wire;

pub use client::{
    Acks, Client, ClusterMetadata, Config, EARLIEST, FetchOptions, Fetched, Header, LATEST, Record, RecordToSend,
    TopicPartition,
};
pub use consumer::{Consumer, ConsumerConfig, Start};
pub use error::{Error, ErrorCode, Result};
pub use producer::{Pending, Producer, ProducerConfig, ProducerRecord, RecordMetadata};

/// The TLS library whose `ClientConfig` [`Config::tls`] takes.
#[cfg(feature = "tls")]
pub use tokio_rustls::rustls;
