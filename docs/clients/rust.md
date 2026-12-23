# Rust Client

A client on tokio that speaks the [native protocol](../transport/native-protocol.md). What it reads is not copied: the
key, the value and the header values of a record are `Bytes` that point into the frame they came in. Where the broker
has compressed the frame, that is the decompressed one.

The client is young: its version is 0.1, it is not on crates.io yet, and its API may change.

## Install

Rust 1.85 or later.

```toml
[dependencies]
surgewave-client = { git = "https://github.com/Kuestenlogik/Surgewave" }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

## Produce

```rust
use surgewave::{Client, Config, Producer, ProducerConfig, ProducerRecord};

let client = Client::connect("localhost:9092", Config::default()).await?;
let producer = Producer::new(&client, ProducerConfig::default());
let written = producer.send(ProducerRecord::new("orders", "new").key("4711")).await?;
println!("{}-{} at {}", written.topic, written.partition, written.offset);
producer.close().await;
```

- `send` returns once the record is written. With `Acks::All`, the default, that is once every in-sync replica has it;
  with `Acks::Leader` once the leader has it.
- `enqueue` hands a record over and returns a `Pending`, a future, so that the next record need not wait. `flush` waits
  for all. Dropping the future does not take the record back.
- Records for the same partition keep their order. While a request for a partition is under way, the next records for
  it gather and go together in the one after it.
- The key decides about the partition, with the hash of Kafka's Java client. Records without a key take turns, and
  `.partition(2)` names one.

## Consume

```rust
use surgewave::{Consumer, ConsumerConfig, Start};

let mut consumer = Consumer::new(&client, ConsumerConfig {
    topics: vec!["orders".into()],
    group: Some("billing".into()),
    start: Start::Earliest,
    ..ConsumerConfig::default()
});
for record in consumer.poll(500).await? {
    println!("{:?}: {:?}", record.key, record.value);
}
consumer.close().await?;
```

A `poll` that is dropped loses no records, so it may stand in a `select!` or a `timeout`. A record that is kept keeps the
frame it came in in memory; copy what is to stay for long. Without a `group` every partition is read; `assign` and
`seek` name partitions and offsets.

How a group divides the partitions and what is committed when is said in
[Clients for other languages](native-clients.md#consumer-groups).

## Topics and offsets

`Client` has `create_topic`, `delete_topic`, `metadata`, `offset_for`, `commit_offset` and `committed_offset`, and with
`produce` and `fetch` the requests the producer and the consumer are made of.

## TLS

With the feature `tls`, `Config::tls` takes a `ClientConfig` of rustls, which the crate exports as `surgewave::rustls`.

## Errors

A refusal of the broker is `Error::Broker` with its `code`. The others are `Error::ConnectionLost`, `Error::Timeout`,
`Error::Closed`, `Error::Protocol` and `Error::Invalid`. What they mean for a record that was being sent is said in
[Clients for other languages](native-clients.md#failures).

## Next steps

- [Clients for other languages](native-clients.md): what the Python, Go and Rust clients have in common
- [An example program](https://github.com/Kuestenlogik/Surgewave/blob/main/clients/rust/examples/pipe.rs)
