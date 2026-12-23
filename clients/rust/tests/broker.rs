//! The client against running brokers, which `clients/testing/with-brokers.mjs` starts. Without them these tests do
//! nothing but say so.

use std::collections::HashMap;
use std::time::Duration;

use bytes::Bytes;
use futures_util::future::try_join_all;
use surgewave::{
    Acks, Client, Config, Consumer, ConsumerConfig, EARLIEST, Error, ErrorCode, FetchOptions, LATEST, Producer,
    ProducerConfig, ProducerRecord, Record, RecordToSend, Start, TopicPartition,
};
use tokio::time::timeout;

fn server(name: &str) -> Option<String> {
    let address = std::env::var(name).ok();
    if address.is_none() {
        eprintln!("skipped, {name} is not set: run the tests with clients/testing/with-brokers.mjs");
    }
    address
}

async fn connect(address: &str) -> Client {
    Client::connect(address, Config::default()).await.unwrap()
}

/// A client of the named brokers and a name no other test uses.
async fn setup(brokers: &str) -> Option<(Client, String)> {
    let client = connect(&server(brokers)?).await;
    let random = std::hash::BuildHasher::hash_one(&std::hash::RandomState::new(), brokers);
    Some((client, format!("rust-{random:x}")))
}

macro_rules! setup {
    ($brokers:literal) => {
        match setup($brokers).await {
            Some(found) => found,
            None => return,
        }
    };
}

async fn write(client: &Client, topic: &str, partition: i32, values: &[&'static str]) {
    let records: Vec<_> = values
        .iter()
        .map(|value| RecordToSend { value: Some(Bytes::from_static(value.as_bytes())), ..RecordToSend::default() })
        .collect();
    client.produce(topic, partition, &records, Acks::All).await.unwrap();
}

fn reads(topic: &str, group: Option<&str>) -> ConsumerConfig {
    ConsumerConfig {
        topics: vec![topic.to_owned()],
        group: group.map(str::to_owned),
        start: Start::Earliest,
        session_timeout: Duration::from_secs(10),
        ..ConsumerConfig::default()
    }
}

async fn read(consumer: &mut Consumer, count: usize) -> Vec<Record> {
    let mut records = Vec::new();
    let reading = async {
        while records.len() < count {
            records.extend(consumer.poll(500).await.unwrap());
        }
    };
    timeout(Duration::from_secs(30), reading).await.expect("the records are read in time");
    records
}

async fn nothing(consumer: &mut Consumer, wait: Duration) {
    if let Ok(read) = timeout(wait, consumer.poll(500)).await {
        panic!("read {read:?}");
    }
}

fn values(records: &[Record]) -> Vec<&str> {
    records.iter().map(|record| std::str::from_utf8(record.value.as_ref().unwrap()).unwrap()).collect()
}

#[tokio::test]
async fn a_record_comes_back_as_it_was_sent() {
    let (client, topic) = setup!("SURGEWAVE_BOOTSTRAP");
    client.create_topic(&topic, 2, 1, &[]).await.unwrap();
    let producer = Producer::new(&client, ProducerConfig::default());
    let record = ProducerRecord::new(topic.as_str(), "value").key("key").header("a", "1").header("a", "");
    let written = producer.send(record.partition(1).timestamp(1_700_000_000_123)).await.unwrap();
    assert_eq!((&*written.topic, written.partition, written.offset), (topic.as_str(), 1, 0));
    producer.send(ProducerRecord::new(topic.as_str(), "").partition(1)).await.unwrap();

    // At least one batch is read, however little is asked for.
    let little = FetchOptions { max_bytes: 1, ..FetchOptions::default() };
    assert!(!client.fetch(&topic, 1, 0, little).await.unwrap().records.is_empty());

    let fetched = client.fetch(&topic, 1, 0, FetchOptions::default()).await.unwrap();
    assert_eq!((fetched.high_watermark, fetched.next_offset, fetched.records.len()), (2, 2, 2));
    let [first, second] = &fetched.records[..] else { unreachable!() };
    assert_eq!((first.key.as_deref(), first.value.as_deref()), (Some(&b"key"[..]), Some(&b"value"[..])));
    assert_eq!((first.timestamp, first.offset), (1_700_000_000_123, 0));
    let headers: Vec<_> = first.headers.iter().map(|header| (header.key.as_str(), header.value.as_deref())).collect();
    assert_eq!(headers, [("a", Some(&b"1"[..])), ("a", Some(&b""[..]))]);
    assert_eq!((&second.key, &second.value, second.headers.len()), (&None, &None, 0));
    assert!(second.timestamp > first.timestamp);
}

#[tokio::test]
async fn a_large_answer_comes_compressed_and_whole() {
    let (client, topic) = setup!("SURGEWAVE_BOOTSTRAP");
    client.create_topic(&topic, 1, 1, &[]).await.unwrap();
    let producer = Producer::new(&client, ProducerConfig::default());
    let sent: Vec<_> = (0..40).map(|i| format!("{i}:{}", "surgewave ".repeat(2000))).collect();
    try_join_all(sent.iter().map(|value| producer.send(ProducerRecord::new(topic.as_str(), value.clone()))))
        .await
        .unwrap();
    let mut consumer = Consumer::new(&client, reads(&topic, None));
    assert_eq!(values(&read(&mut consumer, 40).await), sent);
}

#[tokio::test(flavor = "multi_thread")]
async fn sends_stay_in_order() {
    let (client, topic) = setup!("SURGEWAVE_BOOTSTRAP");
    client.create_topic(&topic, 3, 1, &[]).await.unwrap();
    let config = ProducerConfig { acks: Acks::Leader, max_batch_bytes: 2000, max_waiting_bytes: 10_000 };
    let producer = Producer::new(&client, config);
    let senders = (0..10).map(|sender| {
        let (producer, topic) = (producer.clone(), topic.clone());
        tokio::spawn(async move {
            for i in 0..300 {
                let record = ProducerRecord::new(topic.as_str(), i.to_string()).key(format!("k{sender}"));
                drop(producer.enqueue(record).await.unwrap());
            }
        })
    });
    try_join_all(senders).await.unwrap();
    producer.close().await;
    let refused = producer.send(ProducerRecord::new(topic.as_str(), "x")).await.unwrap_err();
    assert_eq!(refused, Error::Closed);

    let mut next = HashMap::new();
    for record in read(&mut Consumer::new(&client, reads(&topic, None)), 3000).await {
        let expected: &mut u32 = next.entry(record.key.clone()).or_default();
        assert_eq!(values(&[record]), [expected.to_string()]);
        *expected += 1;
    }
}

#[tokio::test]
async fn a_topic_is_made_by_a_broker_that_makes_them() {
    let (client, topic) = setup!("SURGEWAVE_BOOTSTRAP");
    let producer = Producer::new(&client, ProducerConfig::default());
    for expected in [0, 1, 2, 0, 1, 2] {
        assert_eq!(producer.send(ProducerRecord::new(topic.as_str(), "x")).await.unwrap().partition, expected);
    }
}

#[tokio::test]
async fn a_topic_nobody_made_is_an_error_where_they_are_not_made() {
    let (client, topic) = setup!("SURGEWAVE_CLUSTER");
    let producer = Producer::new(&client, ProducerConfig::default());
    let refused = producer.send(ProducerRecord::new(topic.as_str(), "x")).await.unwrap_err();
    assert_eq!(refused.code(), Some(ErrorCode::TOPIC_NOT_FOUND));
}

#[tokio::test]
async fn the_offset_of_a_time_is_found() {
    let (client, topic) = setup!("SURGEWAVE_BOOTSTRAP");
    client.create_topic(&topic, 1, 1, &[]).await.unwrap();
    for i in 0..3 {
        let record = RecordToSend { timestamp: Some(1_700_000_000_000 + i * 1000), ..RecordToSend::default() };
        client.produce(&topic, 0, &[record], Acks::All).await.unwrap();
    }
    for (timestamp, expected) in [(EARLIEST, 0), (LATEST, 3), (1_700_000_000_500, 1)] {
        assert_eq!(client.offset_for(&topic, 0, timestamp).await.unwrap(), expected);
    }
}

#[tokio::test]
async fn what_the_broker_refuses_is_said() {
    let (client, topic) = setup!("SURGEWAVE_BOOTSTRAP");
    client.create_topic(&topic, 1, 1, &[("max.message.bytes", "1000")]).await.unwrap();
    assert!(client.create_topic(&topic, 1, 1, &[]).await.unwrap_err().code().is_some());
    let refused = client.fetch(&topic, 7, 0, FetchOptions::default()).await.unwrap_err();
    assert_eq!(refused.code(), Some(ErrorCode::PARTITION_NOT_FOUND));

    // One record too large does not take those beside it down.
    let producer = Producer::new(&client, ProducerConfig::default());
    let send = |size: usize| producer.send(ProducerRecord::new(topic.as_str(), vec![b'x'; size]));
    let (small, large, another) = tokio::join!(send(5), send(5000), send(7));
    assert_eq!(large.unwrap_err().code(), Some(ErrorCode::MESSAGE_TOO_LARGE));
    assert_eq!((small.unwrap().offset, another.unwrap().offset), (0, 1));

    client.delete_topic(&topic).await.unwrap();
    assert!(!client.metadata(&[]).await.unwrap().topics.contains_key(&topic));
}

#[tokio::test]
async fn a_group_divides_the_partitions_and_goes_on_where_it_was() {
    let (client, topic) = setup!("SURGEWAVE_BOOTSTRAP");
    client.create_topic(&topic, 4, 1, &[]).await.unwrap();
    for partition in 0..4 {
        write(&client, &topic, partition, &["old"; 10]).await;
    }
    let mut first = Consumer::new(&client, reads(&topic, Some(&topic)));
    read(&mut first, 40).await;
    assert_eq!(first.assignment().count(), 4);

    let mut second = Consumer::new(&client, reads(&topic, Some(&topic)));
    while first.assignment().count() != 2 || second.assignment().count() != 2 {
        tokio::join!(nothing(&mut first, Duration::from_millis(200)), nothing(&mut second, Duration::from_millis(200)));
    }
    assert!(first.assignment().all(|partition| !second.assignment().any(|other| other == partition)));
    for partition in 0..4 {
        write(&client, &topic, partition, &["new"]).await;
    }
    let (of_first, of_second) = tokio::join!(read(&mut first, 2), read(&mut second, 2));
    assert_eq!(values(&[of_first, of_second].concat()), ["new"; 4]);

    second.commit().await.unwrap();
    second.close().await.unwrap();
    while first.assignment().count() != 4 {
        nothing(&mut first, Duration::from_millis(200)).await;
    }
    first.close().await.unwrap();
    for partition in 0..4 {
        assert_eq!(client.committed_offset(&topic, &topic, partition).await.unwrap(), Some(11));
    }
    nothing(&mut Consumer::new(&client, reads(&topic, Some(&topic))), Duration::from_secs(2)).await;
}

#[tokio::test]
async fn a_record_that_was_not_processed_is_read_again() {
    let (client, topic) = setup!("SURGEWAVE_BOOTSTRAP");
    client.create_topic(&topic, 1, 1, &[]).await.unwrap();
    write(&client, &topic, 0, &["0", "1", "2"]).await;
    let mut consumer = Consumer::new(&client, reads(&topic, Some(&topic)));
    consumer.next().await.unwrap();
    assert_eq!(values(&[consumer.next().await.unwrap()]), ["1"]);
    consumer.close().await.unwrap();
    let mut consumer = Consumer::new(&client, reads(&topic, Some(&topic)));
    assert_eq!(values(&read(&mut consumer, 2).await), ["1", "2"]);
}

#[tokio::test]
async fn the_offsets_are_committed_while_it_reads() {
    let (client, topic) = setup!("SURGEWAVE_BOOTSTRAP");
    client.create_topic(&topic, 1, 1, &[]).await.unwrap();
    write(&client, &topic, 0, &["0", "1", "2"]).await;
    let config = ConsumerConfig { commit_interval: Some(Duration::from_millis(200)), ..reads(&topic, Some(&topic)) };
    let mut consumer = Consumer::new(&client, config);
    read(&mut consumer, 3).await;
    assert_eq!(client.committed_offset(&topic, &topic, 0).await.unwrap(), None);
    nothing(&mut consumer, Duration::from_secs(1)).await;
    assert_eq!(client.committed_offset(&topic, &topic, 0).await.unwrap(), Some(3));
}

#[tokio::test]
async fn partitions_can_be_named_and_positions_moved() {
    let (client, topic) = setup!("SURGEWAVE_BOOTSTRAP");
    client.create_topic(&topic, 2, 1, &[]).await.unwrap();
    write(&client, &topic, 1, &["0", "1", "2", "3", "4"]).await;
    let partition = TopicPartition::new(topic.as_str(), 1);
    let mut consumer = Consumer::new(&client, ConsumerConfig::default());
    assert!(matches!(consumer.poll(1).await, Err(Error::Invalid(_))));
    consumer.assign([(partition.clone(), Start::At(3))]).await.unwrap();
    assert_eq!(values(&read(&mut consumer, 2).await), ["3", "4"]);
    consumer.seek(&partition, Start::At(1)).await.unwrap();
    assert_eq!(values(&read(&mut consumer, 4).await), ["1", "2", "3", "4"]);
    consumer.seek(&partition, Start::Earliest).await.unwrap();
    assert_eq!(values(&read(&mut consumer, 5).await), ["0", "1", "2", "3", "4"]);
}

#[tokio::test]
async fn a_member_finds_a_topic_that_is_made_later() {
    let (client, topic) = setup!("SURGEWAVE_CLUSTER");
    let config = ConsumerConfig { session_timeout: Duration::from_secs(6), ..reads(&topic, Some(&topic)) };
    let mut consumer = Consumer::new(&client, config);
    nothing(&mut consumer, Duration::from_millis(500)).await;
    client.create_topic(&topic, 2, 1, &[]).await.unwrap();
    write(&client, &topic, 1, &["late"]).await;
    assert_eq!(values(&read(&mut consumer, 1).await), ["late"]);
}

#[tokio::test]
async fn requests_go_to_the_broker_they_belong_to() {
    let (client, topic) = setup!("SURGEWAVE_CLUSTER");
    client.create_topic(&topic, 6, 3, &[]).await.unwrap();
    for partition in 0..6 {
        write(&client, &topic, partition, &["x"; 10]).await;
    }
    let mut leaders = client.metadata(&[&topic]).await.unwrap().topics[&topic].to_vec();
    leaders.sort_unstable();
    leaders.dedup();
    assert!(leaders.len() > 1, "all partitions are led by {leaders:?}");
    // A client that knows nothing but one broker.
    let brokers = server("SURGEWAVE_CLUSTER").unwrap();
    let another = connect(brokers.split(',').next().unwrap()).await;
    let mut consumer = Consumer::new(&another, reads(&topic, Some(&topic)));
    read(&mut consumer, 60).await;
    consumer.commit().await.unwrap();
    for partition in 0..6 {
        assert_eq!(client.committed_offset(&topic, &topic, partition).await.unwrap(), Some(10));
    }
}

#[tokio::test]
async fn a_poll_that_is_given_up_does_not_leave_the_group_waiting() {
    let (client, topic) = setup!("SURGEWAVE_BOOTSTRAP");
    client.create_topic(&topic, 2, 1, &[]).await.unwrap();
    write(&client, &topic, 0, &["x"]).await;
    let mut consumer = Consumer::new(&client, reads(&topic, Some(&topic)));
    let mut records = Vec::new();
    let polling = async {
        while records.is_empty() {
            if let Ok(polled) = timeout(Duration::from_millis(1), consumer.poll(1)).await {
                records = polled.unwrap();
            }
        }
    };
    timeout(Duration::from_secs(10), polling).await.expect("the group is joined in time");
    assert_eq!(values(&records), ["x"]);
}

#[cfg(feature = "tls")]
#[tokio::test]
async fn tls_with_a_certificate_that_is_trusted_and_one_that_is_not() {
    use surgewave::rustls::pki_types::{CertificateDer, pem::PemObject};
    use surgewave::rustls::{ClientConfig, RootCertStore};

    let (Some(address), Some(certificate)) = (server("SURGEWAVE_TLS"), server("SURGEWAVE_TLS_CA")) else { return };
    let with = |roots: RootCertStore| {
        let mut config = Config::default();
        let provider = surgewave::rustls::crypto::aws_lc_rs::default_provider();
        let tls = ClientConfig::builder_with_provider(provider.into()).with_safe_default_protocol_versions().unwrap();
        config.tls = Some(tls.with_root_certificates(roots).with_no_client_auth().into());
        config
    };
    let mut roots = RootCertStore::empty();
    roots.add(CertificateDer::from_pem_file(certificate).unwrap()).unwrap();
    let client = Client::connect(&address, with(roots)).await.unwrap();
    assert!(!client.metadata(&[]).await.unwrap().brokers.is_empty());

    let refused = Client::connect(&address, with(RootCertStore::empty())).await.unwrap_err();
    assert!(
        matches!(&refused, Error::ConnectionLost(why) if why.contains("UnknownIssuer") || why.contains("certificate")),
        "{refused}"
    );
}
