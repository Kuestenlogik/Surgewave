use std::collections::{HashMap, VecDeque};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::{Notify, Semaphore};
use tokio::task::JoinSet;
use tokio::time::Instant;

use crate::client::{Client, EARLIEST, FetchOptions, LATEST, Record, TopicPartition};
use crate::connection::FIRST_BACKOFF;
use crate::error::{Error, Result};
use crate::group::{Membership, Task};

// A broker carries out so many waiting requests of a connection at a time; one more would hold up what is behind it.
const WAITING_FETCHES: usize = 32;
const FETCH_WAIT: Duration = Duration::from_millis(500);
const LONGEST_PAUSE: Duration = Duration::from_secs(5);

/// Where to begin a partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Start {
    /// With what is written from now on.
    #[default]
    Latest,
    /// With the oldest record there is.
    Earliest,
    /// At an offset.
    At(i64),
}

/// What a consumer reads and how.
#[derive(Debug, Clone)]
pub struct ConsumerConfig {
    /// The topics to read. [`Consumer::assign`] names single partitions instead.
    pub topics: Vec<String>,
    /// The consumer group to be a member of. Without one every partition of the topics is read.
    pub group: Option<String>,
    /// Where to begin a partition the group has not committed an offset for.
    pub start: Start,
    /// The time between two commits, 5 seconds by default; `None` leaves committing to [`Consumer::commit`].
    pub commit_interval: Option<Duration>,
    /// Whether records of transactions that are not committed are held back, which is the default.
    pub read_committed: bool,
    /// About how much is read ahead of a partition, 1 MiB by default.
    pub max_fetch_bytes: i32,
    /// After how long the group gives a silent member's partitions to others, 30 seconds by default.
    pub session_timeout: Duration,
    /// How long the other members have to join again when the group changes, 60 seconds by default. A caller that takes
    /// longer than this for the records of one [`Consumer::poll`] may lose its partitions meanwhile.
    pub rebalance_timeout: Duration,
    /// What the group's description names this member by.
    pub client_id: String,
}

impl Default for ConsumerConfig {
    fn default() -> Self {
        ConsumerConfig {
            topics: Vec::new(),
            group: None,
            start: Start::Latest,
            commit_interval: Some(Duration::from_secs(5)),
            read_committed: true,
            max_fetch_bytes: 1024 * 1024,
            session_timeout: Duration::from_secs(30),
            rebalance_timeout: Duration::from_secs(60),
            client_id: "surgewave-rust".into(),
        }
    }
}

/// Reads records from topics.
///
/// With a group the partitions of the topics are divided among the group's members, and the group remembers how far it
/// has read. Without one, every partition of the topics is read, from where [`ConsumerConfig::start`] says.
///
/// The records of a [`poll`](Consumer::poll) count as processed when the next one is made. What is processed is
/// committed every [`ConsumerConfig::commit_interval`], when partitions go to another member, and by
/// [`close`](Consumer::close). Records that were handed out last when the consumer ended are therefore read again unless
/// [`commit`](Consumer::commit) was called: every record is processed at least once.
///
/// A consumer that is dropped without [`close`](Consumer::close) commits nothing and leaves the group when the
/// session times out.
pub struct Consumer {
    client: Client,
    config: Arc<ConsumerConfig>,
    news: Arc<Notify>,
    failure: Arc<Mutex<Option<Error>>>,
    fetches: Arc<Semaphore>,
    membership: Option<Arc<tokio::sync::Mutex<Membership>>>,
    changed: Arc<std::sync::atomic::AtomicBool>,
    joined: bool,
    joining: Option<Task<Result<Positions>>>,
    sources: Vec<Source>,
    handed_out: HashMap<TopicPartition, i64>,
    processed: HashMap<TopicPartition, i64>,
    commits_at: Option<Instant>,
}

type Positions = HashMap<TopicPartition, i64>;

/// A partition that is read ahead of the caller.
struct Source {
    partition: TopicPartition,
    shared: Arc<Shared>,
    _reading: Task<()>,
}

#[derive(Default)]
struct Shared {
    read: Mutex<Read>,
    taken: Notify,
}

#[derive(Default)]
struct Read {
    records: VecDeque<Record>,
    bytes: usize,
}

impl Consumer {
    /// Makes a consumer. It begins with the first [`poll`](Consumer::poll); the client stays open when it is closed.
    pub fn new(client: &Client, config: ConsumerConfig) -> Self {
        let news = Arc::new(Notify::new());
        let membership = config.group.as_ref().filter(|_| !config.topics.is_empty()).map(|group| {
            Arc::new(tokio::sync::Mutex::new(Membership {
                client: client.clone(),
                group: group.clone(),
                topics: config.topics.clone(),
                client_id: config.client_id.clone(),
                session_timeout: config.session_timeout,
                rebalance_timeout: config.rebalance_timeout,
                news: news.clone(),
                member: String::new(),
                generation: -1,
                heartbeats: None,
                changed: Arc::default(),
            }))
        });
        Consumer {
            client: client.clone(),
            config: Arc::new(config),
            news,
            failure: Arc::default(),
            fetches: Arc::new(Semaphore::new(WAITING_FETCHES)),
            membership,
            changed: Arc::default(),
            joined: false,
            joining: None,
            sources: Vec::new(),
            handed_out: HashMap::new(),
            processed: HashMap::new(),
            commits_at: None,
        }
    }

    /// The partitions this consumer reads at the moment.
    pub fn assignment(&self) -> impl Iterator<Item = &TopicPartition> {
        self.sources.iter().map(|source| &source.partition)
    }

    /// Reads exactly these partitions, each from where it says; where that is one end of the partition and the group
    /// has committed an offset for it, that counts.
    ///
    /// It takes the place of [`ConsumerConfig::topics`]: the partitions are not divided among the members of a group.
    pub async fn assign(&mut self, partitions: impl IntoIterator<Item = (TopicPartition, Start)>) -> Result<()> {
        if !self.config.topics.is_empty() {
            return Err(Error::Invalid("a consumer reads topics or the partitions it is assigned, not both".into()));
        }
        let positions = positions(&self.client, self.config.group.as_deref(), partitions).await?;
        self.sources.clear();
        self.handed_out.clear();
        self.begin(positions);
        self.joined = true;
        Ok(())
    }

    /// Goes on reading a partition somewhere else.
    pub async fn seek(&mut self, partition: &TopicPartition, to: Start) -> Result<()> {
        if !self.assignment().any(|assigned| assigned == partition) {
            return Err(Error::Invalid(format!("{partition} is not assigned to this consumer")));
        }
        let positions = positions(&self.client, None, [(partition.clone(), to)]).await?;
        self.sources.retain(|source| source.partition != *partition);
        self.handed_out.remove(partition);
        self.processed.remove(partition);
        self.begin(positions);
        Ok(())
    }

    /// Waits for records and returns those there are, at most `max`.
    ///
    /// Asking says that the records handed out before are processed. Where the group has changed, this joins it again
    /// first. A poll that is dropped loses no records, so it may stand in a `select!` or a `timeout`.
    pub async fn poll(&mut self, max: usize) -> Result<Vec<Record>> {
        self.processed.extend(self.handed_out.drain());
        loop {
            self.be_a_member().await?;
            self.commit_now_and_then().await;
            let records = self.take(max);
            if !records.is_empty() {
                return Ok(records);
            }
            if let Some(failure) = self.failure.lock().unwrap().take() {
                return Err(failure);
            }
            match self.commits_at.filter(|_| !self.processed.is_empty()) {
                Some(due) => tokio::select! {
                    () = self.news.notified() => {}
                    () = tokio::time::sleep_until(due) => {}
                },
                None => self.news.notified().await,
            }
        }
    }

    /// Waits for the next record, which asking for the one after it says is processed.
    pub async fn next(&mut self) -> Result<Record> {
        loop {
            if let Some(record) = self.poll(1).await?.pop() {
                return Ok(record);
            }
        }
    }

    /// Commits everything handed out so far, the latest records included.
    pub async fn commit(&mut self) -> Result<()> {
        self.processed.extend(self.handed_out.drain());
        self.commit_processed().await
    }

    /// Commits what is processed, leaves the group and stops reading.
    pub async fn close(mut self) -> Result<()> {
        self.sources.clear();
        self.joining = None; // which gives the membership free
        let committed = match self.config.commit_interval {
            Some(_) => self.commit_processed().await,
            None => Ok(()),
        };
        if let Some(membership) = &self.membership {
            membership.lock().await.leave().await?;
        }
        committed
    }

    // Which partitions

    async fn be_a_member(&mut self) -> Result<()> {
        let Some(membership) = &self.membership else {
            if !self.joined {
                self.read_every_partition().await?;
            }
            return Ok(());
        };
        if self.joined && !self.changed.load(Ordering::Acquire) {
            return Ok(());
        }
        if self.joining.is_none() {
            // The records handed out are processed, since the caller asks for more: whoever gets the partition next
            // goes on behind them.
            let membership = membership.clone();
            self.sources.clear();
            if self.config.commit_interval.is_some() {
                let _ = self.commit_processed().await;
            }
            self.processed.clear(); // what is not committed by now is read again, maybe by somebody else
            let (client, config) = (self.client.clone(), self.config.clone());
            // A poll that is given up in the middle of this does not end it: the group would wait for a member that has
            // joined and does not know it. The next poll goes on with it.
            self.joining = Some(Task(tokio::spawn(async move {
                let assigned = membership.lock().await.join().await?;
                let partitions = assigned.into_iter().map(|partition| (partition, config.start));
                positions(&client, config.group.as_deref(), partitions).await
            })));
        }
        if let Some(joining) = &mut self.joining {
            let joined = (&mut joining.0).await;
            self.joining = None;
            let positions = joined.unwrap_or(Err(Error::Closed))?;
            if let Some(membership) = &self.membership {
                self.changed = membership.lock().await.changed.clone();
            }
            self.begin(positions);
            self.joined = true;
        }
        Ok(())
    }

    async fn read_every_partition(&mut self) -> Result<()> {
        if self.config.topics.is_empty() {
            return Err(Error::Invalid("a consumer without topics needs partitions: call assign first".into()));
        }
        let mut partitions = Vec::new();
        for topic in &self.config.topics {
            let name: Arc<str> = topic.as_str().into();
            for partition in 0..self.client.partitions_of(topic).await? {
                partitions.push((TopicPartition { topic: name.clone(), partition }, self.config.start));
            }
        }
        let positions = positions(&self.client, None, partitions).await?;
        self.begin(positions);
        self.joined = true;
        Ok(())
    }

    fn begin(&mut self, positions: Positions) {
        for (partition, position) in positions {
            let shared = Arc::<Shared>::default();
            let ahead = Ahead {
                client: self.client.clone(),
                partition: partition.clone(),
                shared: shared.clone(),
                news: self.news.clone(),
                failure: self.failure.clone(),
                fetches: self.fetches.clone(),
                enough: usize::try_from(self.config.max_fetch_bytes).unwrap_or(0),
                options: FetchOptions {
                    max_bytes: self.config.max_fetch_bytes,
                    max_wait: FETCH_WAIT,
                    read_committed: self.config.read_committed,
                },
            };
            let reading = Task(tokio::spawn(ahead.read(position)));
            self.sources.push(Source { partition, shared, _reading: reading });
        }
    }

    // What they have

    fn take(&mut self, max: usize) -> Vec<Record> {
        let mut taken = Vec::new();
        for turn in 0..self.sources.len() {
            if taken.len() >= max {
                // The next call begins with another partition, so that a busy one does not keep the others waiting.
                self.sources.rotate_left(turn);
                break;
            }
            let source = &self.sources[turn];
            let mut read = source.shared.read.lock().unwrap();
            let count = read.records.len().min(max - taken.len());
            if count == 0 {
                continue;
            }
            let start = taken.len();
            taken.extend(read.records.drain(..count));
            read.bytes -= taken[start..].iter().map(size_of).sum::<usize>();
            drop(read);
            source.shared.taken.notify_one();
            if let Some(last) = taken.last() {
                self.handed_out.insert(source.partition.clone(), last.offset + 1);
            }
        }
        taken
    }

    // How far

    async fn commit_now_and_then(&mut self) {
        let Some(interval) = self.config.commit_interval.filter(|_| !self.processed.is_empty()) else { return };
        let now = Instant::now();
        let due = self.commits_at.is_some_and(|due| now >= due);
        if due || self.commits_at.is_none() {
            self.commits_at = Some(now + interval);
        }
        if due {
            let _ = self.commit_processed().await; // what does not succeed is tried again
        }
    }

    async fn commit_processed(&mut self) -> Result<()> {
        let Some(group) = &self.config.group else {
            self.processed.clear();
            return Ok(());
        };
        let (member, generation) = match &self.membership {
            Some(membership) => {
                let membership = membership.lock().await;
                (membership.member.clone(), membership.generation)
            }
            None => (String::new(), -1),
        };
        while let Some((partition, offset)) = self.processed.iter().next() {
            let TopicPartition { topic, partition: number } = partition;
            self.client.commit_as(group, (&member, generation), topic, *number, *offset).await?;
            let partition = partition.clone();
            self.processed.remove(&partition);
        }
        Ok(())
    }
}

/// Finds where to begin each of the partitions.
async fn positions(
    client: &Client,
    group: Option<&str>,
    partitions: impl IntoIterator<Item = (TopicPartition, Start)>,
) -> Result<Positions> {
    let turns = Arc::new(Semaphore::new(WAITING_FETCHES));
    let mut finding = JoinSet::new();
    for (partition, start) in partitions {
        let (client, group, turns) = (client.clone(), group.map(str::to_owned), turns.clone());
        finding.spawn(async move {
            let _turn = turns.acquire().await;
            let TopicPartition { topic, partition: number } = &partition;
            let timestamp = match start {
                Start::At(offset) => return Ok((partition, offset)),
                Start::Latest => LATEST,
                Start::Earliest => EARLIEST,
            };
            if let Some(group) = group {
                if let Some(committed) = client.committed_offset(&group, topic, *number).await? {
                    return Ok((partition, committed));
                }
            }
            let offset = client.offset_for(topic, *number, timestamp).await?;
            Ok((partition, offset))
        });
    }
    let mut found = HashMap::new();
    while let Some(position) = finding.join_next().await {
        let (partition, offset) = position.unwrap_or(Err(Error::Closed))?;
        found.insert(partition, offset);
    }
    Ok(found)
}

/// Reads a partition ahead of the caller.
struct Ahead {
    client: Client,
    partition: TopicPartition,
    shared: Arc<Shared>,
    news: Arc<Notify>,
    failure: Arc<Mutex<Option<Error>>>,
    fetches: Arc<Semaphore>,
    enough: usize,
    options: FetchOptions,
}

impl Ahead {
    async fn read(self, mut position: i64) {
        let mut pause = FIRST_BACKOFF;
        loop {
            // The next records are there when these are used up; more than that would only take memory.
            while self.shared.read.lock().unwrap().bytes >= self.enough.max(1) {
                self.shared.taken.notified().await;
            }
            let turn = self.fetches.acquire().await;
            let fetched = self.client.fetch_as(&self.partition, position, self.options).await;
            drop(turn);
            match fetched {
                Ok(fetched) => {
                    pause = FIRST_BACKOFF;
                    position = fetched.next_offset;
                    if !fetched.records.is_empty() {
                        let mut read = self.shared.read.lock().unwrap();
                        read.bytes += fetched.records.iter().map(size_of).sum::<usize>();
                        read.records.extend(fetched.records);
                        self.news.notify_one();
                    }
                }
                Err(Error::ConnectionLost(_) | Error::Timeout(_)) if !self.client.is_closed() => {
                    tokio::time::sleep(pause).await;
                    pause = (pause * 2).min(LONGEST_PAUSE);
                }
                Err(error) => {
                    *self.failure.lock().unwrap() = Some(error);
                    self.news.notify_one();
                    return;
                }
            }
        }
    }
}

fn size_of(record: &Record) -> usize {
    64 + record.key.as_ref().map_or(0, |key| key.len()) + record.value.as_ref().map_or(0, |value| value.len())
}
