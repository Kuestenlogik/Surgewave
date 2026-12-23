use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use bytes::Bytes;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot, watch};

use crate::client::{Acks, Client, Header, RecordToSend, TopicPartition};
use crate::error::{Error, ErrorCode, Result};
use crate::wire::partition_of;

/// How a producer writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProducerConfig {
    /// What a record is answered after.
    pub acks: Acks,
    /// How much goes into one request, 1 MiB by default; a larger record goes alone.
    pub max_batch_bytes: usize,
    /// How much may wait before [`Producer::send`] waits too, 32 MiB by default.
    pub max_waiting_bytes: u32,
}

impl Default for ProducerConfig {
    fn default() -> Self {
        ProducerConfig { acks: Acks::All, max_batch_bytes: 1024 * 1024, max_waiting_bytes: 32 * 1024 * 1024 }
    }
}

/// A record and where it is to go.
///
/// Without a partition the key decides, as in Kafka's clients; records without a key take turns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProducerRecord {
    topic: Arc<str>,
    partition: Option<i32>,
    record: RecordToSend,
}

impl ProducerRecord {
    /// A record with a value.
    pub fn new(topic: impl Into<Arc<str>>, value: impl Into<Bytes>) -> Self {
        let record = RecordToSend { value: Some(value.into()), ..RecordToSend::default() };
        ProducerRecord { topic: topic.into(), partition: None, record }
    }

    /// Gives it a key.
    pub fn key(mut self, key: impl Into<Bytes>) -> Self {
        self.record.key = Some(key.into());
        self
    }

    /// Adds a header.
    pub fn header(mut self, key: impl Into<String>, value: impl Into<Bytes>) -> Self {
        self.record.headers.push(Header { key: key.into(), value: Some(value.into()) });
        self
    }

    /// Says which partition it goes to.
    pub fn partition(mut self, partition: i32) -> Self {
        self.partition = Some(partition);
        self
    }

    /// Gives it a time, in milliseconds since 1970, UTC. Without one the broker's time is taken.
    pub fn timestamp(mut self, timestamp: i64) -> Self {
        self.record.timestamp = Some(timestamp);
        self
    }
}

/// Where a record has been written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordMetadata {
    /// The topic.
    pub topic: Arc<str>,
    /// The partition.
    pub partition: i32,
    /// The record's place in it.
    pub offset: i64,
}

/// A record on its way. It resolves to where it is written; dropping it does not take the record back.
#[derive(Debug)]
#[must_use = "a record that is not written says so here"]
pub struct Pending(oneshot::Receiver<Result<RecordMetadata>>);

impl Future for Pending {
    type Output = Result<RecordMetadata>;

    fn poll(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.0).poll(context).map(|written| written.unwrap_or(Err(Error::Closed)))
    }
}

/// Writes records to topics. A clone is the same producer.
///
/// Records for the same partition are written in the order they are sent. While a request for a partition is under way,
/// the next records for it gather and go together in the one after it, so that many sends at a time are cheap without a
/// delay for a single one.
#[derive(Clone)]
pub struct Producer(Arc<Inner>);

struct Inner {
    client: Client,
    config: ProducerConfig,
    room: Arc<Semaphore>,
    lanes: Mutex<HashMap<TopicPartition, Lane>>,
    turns: Mutex<HashMap<Arc<str>, i32>>,
    sending: watch::Sender<usize>,
}

/// The records that wait for a partition. One request at a time keeps them in order.
#[derive(Default)]
struct Lane {
    waiting: VecDeque<Waiting>,
    sending: bool,
}

struct Waiting {
    record: RecordToSend,
    size: usize,
    written: oneshot::Sender<Result<RecordMetadata>>,
    _room: OwnedSemaphorePermit,
}

impl Producer {
    /// Makes a producer. The client stays open when the producer is closed.
    pub fn new(client: &Client, config: ProducerConfig) -> Self {
        Producer(Arc::new(Inner {
            client: client.clone(),
            config,
            room: Arc::new(Semaphore::new(config.max_waiting_bytes as usize)),
            lanes: Mutex::default(),
            turns: Mutex::default(),
            sending: watch::Sender::new(0),
        }))
    }

    /// Writes a record and returns where it is.
    pub async fn send(&self, record: ProducerRecord) -> Result<RecordMetadata> {
        self.enqueue(record).await?.await
    }

    /// Hands a record over, so that the next one need not wait for it to be written.
    pub async fn enqueue(&self, record: ProducerRecord) -> Result<Pending> {
        let inner = &self.0;
        let ProducerRecord { topic, partition, record } = record;
        let partition = match partition {
            Some(partition) => partition,
            None => {
                let count = inner.client.partitions_of(&topic).await?;
                match record.key.as_deref() {
                    Some(key) if !key.is_empty() => partition_of(key, count),
                    _ => {
                        let mut turns = inner.turns.lock().unwrap();
                        let turn = turns.entry(topic.clone()).or_default();
                        let partition = *turn % count;
                        *turn = partition + 1;
                        partition
                    }
                }
            }
        };
        let length = |bytes: &Option<Bytes>| bytes.as_ref().map_or(0, Bytes::len);
        let headers: usize = record.headers.iter().map(|header| 8 + header.key.len() + length(&header.value)).sum();
        let size = 32 + length(&record.key) + length(&record.value) + headers;

        let permits = u32::try_from(size).unwrap_or(u32::MAX).min(inner.config.max_waiting_bytes);
        let room = inner.room.clone().acquire_many_owned(permits).await.map_err(|_| Error::Closed)?;
        let (written, pending) = oneshot::channel();
        let target = TopicPartition { topic, partition };
        let mut lanes = inner.lanes.lock().unwrap();
        let lane = lanes.entry(target.clone()).or_default();
        lane.waiting.push_back(Waiting { record, size, written, _room: room });
        if !lane.sending {
            lane.sending = true;
            inner.sending.send_modify(|sending| *sending += 1);
            tokio::spawn(inner.clone().send_all(target));
        }
        Ok(Pending(pending))
    }

    /// Waits until everything handed over so far is written or has failed.
    pub async fn flush(&self) {
        // The sender is in self, so the channel is not closed.
        let _ = self.0.sending.subscribe().wait_for(|sending| *sending == 0).await;
    }

    /// Writes what waits, and takes nothing more.
    pub async fn close(&self) {
        self.0.room.close();
        self.flush().await;
    }
}

impl Inner {
    fn next_batch(&self, target: &TopicPartition) -> Option<Vec<Waiting>> {
        let mut lanes = self.lanes.lock().unwrap();
        let lane = lanes.get_mut(target)?;
        let Some(first) = lane.waiting.pop_front() else {
            lanes.remove(target);
            return None;
        };
        let mut size = first.size;
        let mut batch = vec![first];
        while let Some(next) = take_if(&mut lane.waiting, self.config.max_batch_bytes.saturating_sub(size)) {
            size += next.size;
            batch.push(next);
        }
        Some(batch)
    }

    async fn send_all(self: Arc<Self>, target: TopicPartition) {
        while let Some(batch) = self.next_batch(&target) {
            self.send(&target, batch).await;
        }
        self.sending.send_modify(|sending| *sending -= 1);
    }

    async fn send(&self, target: &TopicPartition, batch: Vec<Waiting>) {
        let mut records = Vec::with_capacity(batch.len());
        let mut waiting = Vec::with_capacity(batch.len());
        for Waiting { record, written, _room, .. } in batch {
            records.push(record);
            waiting.push((written, _room));
        }
        let result = self.produce(target, &records).await;
        // Refused as a whole because of one of its records, with none of them written.
        if records.len() > 1
            && matches!(&result, Err(error) if matches!(error.code(), Some(ErrorCode::MESSAGE_TOO_LARGE | ErrorCode::INVALID_RECORD)))
        {
            for (record, (written, _room)) in records.iter().zip(waiting) {
                let _ = written.send(self.produce(target, std::slice::from_ref(record)).await);
            }
            return;
        }
        for (offset, (written, _room)) in (0..).zip(waiting) {
            let _ = written.send(result.clone().map(|first| RecordMetadata { offset: first.offset + offset, ..first }));
        }
    }

    async fn produce(&self, target: &TopicPartition, records: &[RecordToSend]) -> Result<RecordMetadata> {
        let offset = self.client.produce(&target.topic, target.partition, records, self.config.acks).await?;
        Ok(RecordMetadata { topic: target.topic.clone(), partition: target.partition, offset })
    }
}

fn take_if(waiting: &mut VecDeque<Waiting>, room: usize) -> Option<Waiting> {
    if waiting.front()?.size <= room { waiting.pop_front() } else { None }
}
