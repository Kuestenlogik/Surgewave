use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;

use crate::connection::{Connection, FIRST_BACKOFF, LONGEST_BACKOFF};
use crate::error::{Error, ErrorCode, Result};
use crate::wire::{OpCode, Reader, Writer};

/// The timestamp that asks [`Client::offset_for`] for the offset the next record gets.
pub const LATEST: i64 = -1;
/// The timestamp that asks [`Client::offset_for`] for the oldest record there is.
pub const EARLIEST: i64 = -2;

/// How a client connects.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Config {
    /// How long connecting to one broker may take, 10 seconds by default.
    pub connect_timeout: Duration,
    /// How long a request may take, looking for its broker included, 30 seconds by default.
    pub request_timeout: Duration,
    /// TLS, for a listener that has it.
    #[cfg(feature = "tls")]
    pub tls: Option<Arc<tokio_rustls::rustls::ClientConfig>>,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            connect_timeout: Duration::from_secs(10),
            request_timeout: Duration::from_secs(30),
            #[cfg(feature = "tls")]
            tls: None,
        }
    }
}

/// What a produced record is answered after.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Acks {
    /// Every in-sync replica has the record.
    #[default]
    All,
    /// The leader has it.
    Leader,
}

/// A partition of a topic.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TopicPartition {
    /// The topic's name.
    pub topic: Arc<str>,
    /// The number of the partition.
    pub partition: i32,
}

impl TopicPartition {
    /// Names a partition.
    pub fn new(topic: impl Into<Arc<str>>, partition: i32) -> Self {
        TopicPartition { topic: topic.into(), partition }
    }
}

impl std::fmt::Display for TopicPartition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}-{}", self.topic, self.partition)
    }
}

/// A header of a record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Header {
    /// The name.
    pub key: String,
    /// The value.
    pub value: Option<Bytes>,
}

/// A record that has been read.
///
/// The broker keeps no difference between a value that is empty and one that is not there: both are read as `None`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    /// Where it was read.
    pub topic: Arc<str>,
    /// Where it was read.
    pub partition: i32,
    /// Its place in the partition.
    pub offset: i64,
    /// Milliseconds since 1970, UTC.
    pub timestamp: i64,
    /// The key.
    pub key: Option<Bytes>,
    /// The value.
    pub value: Option<Bytes>,
    /// The headers, in the order they were written.
    pub headers: Vec<Header>,
}

/// A record that is to be written.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RecordToSend {
    /// The key.
    pub key: Option<Bytes>,
    /// The value.
    pub value: Option<Bytes>,
    /// The headers.
    pub headers: Vec<Header>,
    /// Milliseconds since 1970, UTC; without one the broker's time is taken.
    pub timestamp: Option<i64>,
}

/// What [`Client::fetch`] may be told.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FetchOptions {
    /// About how much is read at most, 1 MiB by default. At least one batch is read.
    pub max_bytes: i32,
    /// How long the broker waits where there is nothing yet.
    pub max_wait: Duration,
    /// Whether records of transactions that are not committed are held back, which is the default.
    pub read_committed: bool,
}

impl Default for FetchOptions {
    fn default() -> Self {
        FetchOptions { max_bytes: 1024 * 1024, max_wait: Duration::ZERO, read_committed: true }
    }
}

/// What a partition had at an offset.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Fetched {
    /// The records.
    pub records: Vec<Record>,
    /// Up to where the partition can be read.
    pub high_watermark: i64,
    /// Where to go on reading. It is beyond the last record where records are held back from the reader.
    pub next_offset: i64,
}

/// The brokers and topics of a cluster.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ClusterMetadata {
    /// The address of each broker by its id.
    pub brokers: HashMap<i32, String>,
    /// The leader of each partition by the topic's name, -1 where there is none.
    pub topics: HashMap<String, Arc<[i32]>>,
}

/// A client of a Surgewave cluster. A clone is the same client.
///
/// It keeps one connection per broker, sends each request to the broker that leads the partition or coordinates the
/// group, and follows when that changes. [`Producer`](crate::Producer) and [`Consumer`](crate::Consumer) are built on it.
#[derive(Clone)]
pub struct Client(Arc<Inner>);

struct Inner {
    config: Config,
    bootstrap: Vec<String>,
    state: Mutex<State>,
}

/// The connection to a broker, once there is one. Whoever holds the lock is connecting.
type Slot = Arc<tokio::sync::Mutex<Option<Arc<Connection>>>>;

#[derive(Default)]
struct State {
    slots: HashMap<String, Slot>,
    open: HashMap<String, Arc<Connection>>,
    metadata: ClusterMetadata,
    coordinators: HashMap<String, String>,
    closed: bool,
}

/// The broker a request belongs to.
#[derive(Clone, Copy)]
enum Target<'a> {
    Any,
    Leader(&'a str, i32),
    Coordinator(&'a str),
}

impl std::fmt::Debug for Client {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Client").field("bootstrap", &self.0.bootstrap).finish_non_exhaustive()
    }
}

impl Client {
    /// Connects to one of the brokers, which are named as `host:port` and separated by commas. The others are found.
    pub async fn connect(bootstrap: &str, config: Config) -> Result<Client> {
        let servers = bootstrap.split(',').map(str::trim).filter(|server| !server.is_empty());
        let bootstrap: Vec<_> = servers.map(with_port).collect();
        if bootstrap.is_empty() {
            return Err(Error::Invalid("no broker named".into()));
        }
        let client = Client(Arc::new(Inner { config, bootstrap, state: Mutex::default() }));
        client.any().await?;
        Ok(client)
    }

    /// Closes the connections; what waits for an answer fails. Dropping the last clone does this too.
    pub fn close(&self) {
        let mut state = self.0.state.lock().unwrap();
        state.closed = true;
        state.slots.clear();
        for (_, connection) in state.open.drain() {
            connection.close();
        }
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.0.state.lock().unwrap().closed
    }

    // Topics

    /// The brokers and the named topics, or all topics. A topic that does not exist is not in the answer.
    pub async fn metadata(&self, topics: &[&str]) -> Result<ClusterMetadata> {
        let mut request = Writer::new().count16(topics.len());
        for topic in topics {
            request = request.string(topic);
        }
        let answer = self.send(Target::Any, OpCode::GetMetadata, request, true, Duration::ZERO).await?;
        let found = read_metadata(answer)?;
        let known = &mut self.0.state.lock().unwrap().metadata;
        known.brokers = found.brokers.clone();
        known.topics.retain(|name, _| !topics.is_empty() && !topics.contains(&name.as_str()));
        known.topics.extend(found.topics.iter().map(|(name, leaders)| (name.clone(), leaders.clone())));
        Ok(found)
    }

    /// Creates a topic.
    pub async fn create_topic(
        &self,
        name: &str,
        partitions: i32,
        replication_factor: i16,
        config: &[(&str, &str)],
    ) -> Result<()> {
        let mut request = Writer::new().string(name).i32(partitions).i16(replication_factor).count16(config.len());
        for (key, value) in config {
            request = request.string(key).string(value);
        }
        self.send(Target::Any, OpCode::CreateTopic, request, false, Duration::ZERO).await?;
        Ok(())
    }

    /// Deletes a topic with its records.
    pub async fn delete_topic(&self, name: &str) -> Result<()> {
        let request = Writer::new().string(name);
        self.send(Target::Any, OpCode::DeleteTopic, request, false, Duration::ZERO).await?;
        self.0.state.lock().unwrap().metadata.topics.remove(name);
        Ok(())
    }

    /// How many partitions a topic has. A broker that creates topics on demand creates this one.
    pub async fn partitions_of(&self, topic: &str) -> Result<i32> {
        Ok(self.leaders_of(topic).await?.len() as i32)
    }

    async fn leaders_of(&self, topic: &str) -> Result<Arc<[i32]>> {
        if let Some(known) = self.0.state.lock().unwrap().metadata.topics.get(topic) {
            return Ok(known.clone());
        }
        if let Some(found) = self.metadata(&[topic]).await?.topics.remove(topic) {
            return Ok(found);
        }
        // The broker decides whether a topic nobody created is made here; asking for an offset has it do so.
        let request = Writer::new().string(topic).i32(0).i64(LATEST);
        self.send(Target::Any, OpCode::ListOffsets, request, true, Duration::ZERO).await?;
        let found = self.metadata(&[topic]).await?.topics.remove(topic);
        found.ok_or_else(|| Error::broker(ErrorCode::TOPIC_NOT_FOUND, topic))
    }

    // Records

    /// Writes records to a partition, all of them or none, and returns the offset of the first.
    ///
    /// It is not sent again once a broker may have it: a connection that ends or a time that runs out before the
    /// answer leaves open whether the records are written.
    pub async fn produce(&self, topic: &str, partition: i32, records: &[RecordToSend], acks: Acks) -> Result<i64> {
        if records.is_empty() {
            return Err(Error::Invalid("no records to write".into()));
        }
        let mut request = Writer::new().string(topic).i32(partition).count32(records.len());
        for record in records {
            request = request.blob(record.key.as_deref()).blob(record.value.as_deref()).headers(&record.headers);
        }
        request = request.i16(match acks {
            Acks::All => -1,
            Acks::Leader => 1,
        });
        if records.iter().any(|record| record.timestamp.is_some()) {
            for record in records {
                request = request.i64(record.timestamp.unwrap_or(-1));
            }
        }
        let target = Target::Leader(topic, partition);
        self.send(target, OpCode::Produce, request, false, Duration::ZERO).await?.i64()
    }

    /// Reads a partition from an offset.
    pub async fn fetch(&self, topic: &str, partition: i32, offset: i64, options: FetchOptions) -> Result<Fetched> {
        self.fetch_as(&TopicPartition::new(topic, partition), offset, options).await
    }

    pub(crate) async fn fetch_as(&self, from: &TopicPartition, offset: i64, options: FetchOptions) -> Result<Fetched> {
        let request = Writer::new().string(&from.topic).i32(from.partition).i64(offset).i32(options.max_bytes);
        let wait = i32::try_from(options.max_wait.as_millis()).unwrap_or(i32::MAX);
        let request = request.i32(wait).i8(options.read_committed.into());
        let target = Target::Leader(&from.topic, from.partition);
        let mut answer = self.send(target, OpCode::Fetch, request, true, options.max_wait).await?;
        let high_watermark = answer.i64()?;
        let count = answer.count32(28)?;
        let mut records = Vec::with_capacity(count);
        for _ in 0..count {
            let record = Record {
                topic: from.topic.clone(),
                partition: from.partition,
                offset: answer.i64()?,
                timestamp: answer.i64()?,
                key: answer.blob()?,
                value: answer.blob()?,
                headers: answer.headers()?,
            };
            // The broker answers with whole batches, which may begin before the offset.
            if record.offset >= offset {
                records.push(record);
            }
        }
        Ok(Fetched { records, high_watermark, next_offset: answer.i64()?.max(offset) })
    }

    /// The offset of the first record from a time on, in milliseconds since 1970, or that of [`EARLIEST`] or
    /// [`LATEST`].
    pub async fn offset_for(&self, topic: &str, partition: i32, timestamp: i64) -> Result<i64> {
        let request = Writer::new().string(topic).i32(partition).i64(timestamp);
        let target = Target::Leader(topic, partition);
        self.send(target, OpCode::ListOffsets, request, true, Duration::ZERO).await?.i64()
    }

    // Groups

    /// Says that a group goes on reading a partition from an offset.
    pub async fn commit_offset(&self, group: &str, topic: &str, partition: i32, offset: i64) -> Result<()> {
        self.commit_as(group, ("", -1), topic, partition, offset).await
    }

    pub(crate) async fn commit_as(
        &self,
        group: &str,
        (member, generation): (&str, i32),
        topic: &str,
        partition: i32,
        offset: i64,
    ) -> Result<()> {
        let request = Writer::new().string(group).string(member).i32(generation);
        let request = request.string(topic).i32(partition).i64(offset);
        self.on_coordinator(group, OpCode::CommitOffset, request, Duration::ZERO).await?;
        Ok(())
    }

    /// Where a group goes on reading a partition, or `None` where it has not committed.
    pub async fn committed_offset(&self, group: &str, topic: &str, partition: i32) -> Result<Option<i64>> {
        let request = Writer::new().string(group).string(topic).i32(partition);
        let offset = self.on_coordinator(group, OpCode::FetchOffset, request, Duration::ZERO).await?.i64()?;
        Ok((offset >= 0).then_some(offset))
    }

    /// Sends to the group's coordinator; the answer is read up to behind its error code.
    pub(crate) async fn on_coordinator(
        &self,
        group: &str,
        operation: OpCode,
        request: Writer,
        extra_time: Duration,
    ) -> Result<Reader> {
        self.send(Target::Coordinator(group), operation, request, true, extra_time).await
    }

    // Requests

    /// Finds the broker a request belongs to and sends it there, again and a little slower each time while the broker
    /// is another one by now or cannot be reached. A request that is not repeatable is sent again only where it was
    /// refused.
    async fn send(
        &self,
        target: Target<'_>,
        operation: OpCode,
        request: Writer,
        repeatable: bool,
        extra_time: Duration,
    ) -> Result<Reader> {
        let payload = request.finish()?;
        let within = self.0.config.request_timeout + extra_time;
        let mut failure = None;
        // Looking for a broker is a request as well, hence the box.
        let sending = Box::pin(self.attempts(target, operation, payload, repeatable, &mut failure));
        match tokio::time::timeout(within, sending).await {
            Ok(result) => result,
            Err(_) => Err(Error::Timeout(match failure {
                Some(failure) => format!("{operation:?} within {within:?}: {failure}"),
                None => format!("{operation:?} within {within:?}"),
            })),
        }
    }

    async fn attempts(
        &self,
        target: Target<'_>,
        operation: OpCode,
        payload: Bytes,
        repeatable: bool,
        failure: &mut Option<Error>,
    ) -> Result<Reader> {
        let mut backoff = FIRST_BACKOFF;
        loop {
            let mut sent = false;
            match self.attempt(target, operation, payload.clone(), &mut sent).await {
                Err(error @ Error::ConnectionLost(_)) => {
                    self.forget(target);
                    if self.is_closed() {
                        return Err(Error::Closed);
                    }
                    if sent && !repeatable {
                        return Err(error);
                    }
                    *failure = Some(error);
                }
                Err(error @ Error::Broker { .. }) => match error.code() {
                    // The leader of a partition, or the coordinator of a group, is another broker, or is not there yet.
                    Some(
                        ErrorCode::NOT_LEADER
                        | ErrorCode::NOT_COORDINATOR
                        | ErrorCode::COORDINATOR_NOT_AVAILABLE
                        | ErrorCode::NOT_CONTROLLER,
                    ) => {
                        self.forget(target);
                        *failure = Some(error);
                    }
                    // The leader of a partition that was made a moment ago has not heard of it yet.
                    Some(ErrorCode::TOPIC_NOT_FOUND | ErrorCode::PARTITION_NOT_FOUND)
                        if sent && matches!(target, Target::Leader(..)) =>
                    {
                        self.forget(target);
                        *failure = Some(error);
                    }
                    _ => return Err(error),
                },
                result => return result,
            }
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(LONGEST_BACKOFF);
        }
    }

    async fn attempt(&self, target: Target<'_>, operation: OpCode, payload: Bytes, sent: &mut bool) -> Result<Reader> {
        let connection = match target {
            Target::Any => self.any().await?,
            Target::Leader(topic, partition) => self.to(&self.leader(topic, partition).await?).await?,
            Target::Coordinator(group) => self.to(&self.coordinator(group).await?).await?,
        };
        let answer = Reader(connection.request(operation, payload, sent).await?);
        match target {
            Target::Coordinator(_) => behind_its_code(answer),
            _ => Ok(answer),
        }
    }

    fn forget(&self, target: Target<'_>) {
        let mut state = self.0.state.lock().unwrap();
        match target {
            Target::Any => {}
            Target::Leader(topic, _) => drop(state.metadata.topics.remove(topic)),
            Target::Coordinator(group) => drop(state.coordinators.remove(group)),
        }
    }

    async fn leader(&self, topic: &str, partition: i32) -> Result<String> {
        let leader = |leaders: &[i32]| usize::try_from(partition).ok().and_then(|p| leaders.get(p).copied());
        let mut found = leader(&self.leaders_of(topic).await?);
        if found.is_none() {
            // It may have been given more.
            found = self.metadata(&[topic]).await?.topics.get(topic).and_then(|leaders| leader(leaders));
        }
        let named = || TopicPartition::new(topic, partition).to_string();
        let id = found.ok_or_else(|| Error::broker(ErrorCode::PARTITION_NOT_FOUND, named()))?;
        let state = self.0.state.lock().unwrap();
        let address = state.metadata.brokers.get(&id).cloned();
        address.ok_or_else(|| Error::broker(ErrorCode::NOT_LEADER, format!("{} has no leader", named())))
    }

    async fn coordinator(&self, group: &str) -> Result<String> {
        if let Some(known) = self.0.state.lock().unwrap().coordinators.get(group) {
            return Ok(known.clone());
        }
        let request = Writer::new().string(group).i8(0).finish()?;
        let answer = self.any().await?.request(OpCode::FindCoordinator, request, &mut false).await?;
        let mut answer = behind_its_code(Reader(answer))?;
        answer.i32()?;
        let found = address(&answer.string()?, answer.i32()?);
        self.0.state.lock().unwrap().coordinators.insert(group.to_owned(), found.clone());
        Ok(found)
    }

    // Connections

    async fn any(&self) -> Result<Arc<Connection>> {
        let addresses: Vec<_> = {
            let state = self.0.state.lock().unwrap();
            if let Some(open) = state.open.values().find(|connection| connection.usable()) {
                return Ok(open.clone());
            }
            state.metadata.brokers.values().chain(&self.0.bootstrap).cloned().collect()
        };
        let mut failure = Error::Closed;
        for address in addresses {
            match self.to(&address).await {
                Err(error) => failure = error,
                connected => return connected,
            }
        }
        Err(failure)
    }

    async fn to(&self, address: &str) -> Result<Arc<Connection>> {
        let slot = {
            let mut state = self.0.state.lock().unwrap();
            if state.closed {
                return Err(Error::Closed);
            }
            state.slots.entry(address.to_owned()).or_default().clone()
        };
        let mut slot = slot.lock().await;
        if let Some(known) = slot.as_ref().filter(|connection| connection.usable()) {
            return Ok(known.clone());
        }
        let connection = Arc::new(Connection::open(address, &self.0.config).await?);
        let mut state = self.0.state.lock().unwrap();
        if state.closed {
            return Err(Error::Closed);
        }
        state.open.insert(address.to_owned(), connection.clone());
        *slot = Some(connection.clone());
        Ok(connection)
    }
}

/// The code is in the frame as well; older brokers have it here alone.
fn behind_its_code(mut answer: Reader) -> Result<Reader> {
    match answer.u16()? {
        0 => Ok(answer),
        code => Err(Error::broker(ErrorCode(code), "")),
    }
}

fn address(host: &str, port: i32) -> String {
    if host.contains(':') { format!("[{host}]:{port}") } else { format!("{host}:{port}") }
}

fn with_port(server: &str) -> String {
    match server.rsplit_once(':') {
        Some((host, _)) if !server.ends_with(']') && (host.ends_with(']') || !host.contains(':')) => server.to_owned(),
        _ => address(server.trim_matches(['[', ']']), 9092),
    }
}

fn read_metadata(mut answer: Reader) -> Result<ClusterMetadata> {
    let mut found = ClusterMetadata::default();
    for _ in 0..answer.count16(10)? {
        let id = answer.i32()?;
        found.brokers.insert(id, address(&answer.string()?, answer.i32()?));
    }
    for _ in 0..answer.count16(8)? {
        answer.u16()?; // the topic's error; one that does not exist is left out
        let name = answer.string()?;
        let mut leaders = vec![-1; answer.count32(10)?];
        for _ in 0..leaders.len() {
            answer.u16()?; // the partition's error, which is that it has no leader
            let (partition, leader) = (answer.i32()?, answer.i32()?);
            let place = usize::try_from(partition).ok().and_then(|p| leaders.get_mut(p));
            *place.ok_or_else(|| Error::Protocol(format!("partition {partition} of {name} is one too many")))? = leader;
        }
        if !leaders.is_empty() {
            found.topics.insert(name, leaders.into());
        }
    }
    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_broker_is_named_with_or_without_its_port() {
        for (server, expected) in [
            ("broker", "broker:9092"),
            ("broker:1", "broker:1"),
            ("[::1]", "[::1]:9092"),
            ("[::1]:7", "[::1]:7"),
            ("::1", "[::1]:9092"),
        ] {
            assert_eq!(with_port(server), expected);
        }
    }
}
