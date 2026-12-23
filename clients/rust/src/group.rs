//! Membership of a consumer group: joining, dividing the partitions, and staying in it.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::client::{Client, TopicPartition};
use crate::error::{Error, ErrorCode, Result};
use crate::wire::{OpCode, Reader, Writer};

/// How often the leader looks whether the topics have other partitions than it has divided.
const LOOKS_FOR_PARTITIONS: Duration = Duration::from_secs(30);

/// A task that ends with whoever has it.
pub(crate) struct Task<T>(pub JoinHandle<T>);

impl<T> Drop for Task<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// A consumer's place in its group.
pub(crate) struct Membership {
    pub client: Client,
    pub group: String,
    pub topics: Vec<String>,
    pub client_id: String,
    pub session_timeout: Duration,
    pub rebalance_timeout: Duration,
    /// Woken when the group has to be joined again.
    pub news: Arc<Notify>,
    pub member: String,
    pub generation: i32,
    pub heartbeats: Option<Task<()>>,
    /// Set by the heartbeats of the current round when it is over.
    pub changed: Arc<AtomicBool>,
}

type Counts = BTreeMap<String, i32>;

fn is_no_member(error: &Error) -> bool {
    matches!(error.code(), Some(ErrorCode::UNKNOWN_MEMBER_ID | ErrorCode::GROUP_NOT_FOUND))
}

fn is_another_round(error: &Error) -> bool {
    matches!(error.code(), Some(ErrorCode::REBALANCE_IN_PROGRESS | ErrorCode::ILLEGAL_GENERATION))
}

impl Membership {
    /// Becomes a member, or joins the next round, and returns the partitions that fall to this member.
    pub async fn join(&mut self) -> Result<Vec<TopicPartition>> {
        self.heartbeats = None;
        loop {
            match self.join_once().await {
                Ok((assigned, divided)) => {
                    self.changed = Arc::default();
                    self.heartbeats = Some(Task(tokio::spawn(self.stay(divided))));
                    return Ok(assigned);
                }
                Err(error) if is_no_member(&error) && !self.member.is_empty() => self.member.clear(),
                Err(error) if is_another_round(&error) => {}
                Err(error) => return Err(error),
            }
        }
    }

    async fn join_once(&mut self) -> Result<(Vec<TopicPartition>, Option<Counts>)> {
        let subscription = write_subscription(&self.topics)?;
        let mut request = Writer::new().string(&self.group);
        request = if self.member.is_empty() { request.no_string() } else { request.string(&self.member) };
        request = request.no_string().string(&self.client_id).string("consumer");
        request = request.i32(millis(self.session_timeout)).i32(millis(self.rebalance_timeout));
        // The two names the .NET client offers too: members of one group need one in common.
        request = request.i16(2).string("range").blob(Some(&subscription));
        request = request.string("roundrobin").blob(Some(&subscription));
        let on = &self.client;
        let mut answer = on.on_coordinator(&self.group, OpCode::JoinGroup, request, self.rebalance_timeout).await?;
        self.generation = answer.i32()?;
        answer.string()?; // the protocol; the leader divides, whichever it is
        let leader = answer.string()?;
        self.member = answer.string()?;
        let mut members = Vec::new();
        for _ in 0..answer.count16(8)? {
            let member = answer.string()?;
            answer.string()?; // its static id
            members.push((member, read_subscription(answer.blob()?)?));
        }

        let mut divided = None;
        let mut shares = HashMap::new();
        if leader == self.member {
            let topics = members.iter().flat_map(|(_, topics)| topics.clone()).map(|topic| (topic, 0)).collect();
            let counts = count(on, &topics).await?;
            shares = divide(&members, &counts);
            divided = Some(counts);
        }
        let mut request = Writer::new().string(&self.group).string(&self.member).i32(self.generation);
        request = request.count16(shares.len());
        for (member, share) in &shares {
            request = request.string(member).blob(Some(&write_assignment(share)?));
        }
        let mut answer = on.on_coordinator(&self.group, OpCode::SyncGroup, request, self.rebalance_timeout).await?;
        Ok((read_assignment(answer.blob()?)?, divided))
    }

    /// Sends heartbeats until the group has to be joined again.
    fn stay(&self, divided: Option<Counts>) -> impl Future<Output = ()> + Send + 'static {
        let (client, group, member) = (self.client.clone(), self.group.clone(), self.member.clone());
        let (generation, changed, news) = (self.generation, self.changed.clone(), self.news.clone());
        let interval = self.session_timeout / 10;
        async move {
            let mut looks_at = Instant::now() + LOOKS_FOR_PARTITIONS;
            loop {
                tokio::time::sleep(interval).await;
                let request = Writer::new().string(&group).string(&member).i32(generation);
                match client.on_coordinator(&group, OpCode::Heartbeat, request, Duration::ZERO).await {
                    Err(error) if is_no_member(&error) || is_another_round(&error) => break,
                    Err(Error::Closed) => return,
                    // It is tried again; a broker that has not heard of this member for too long says so.
                    Err(_) => continue,
                    Ok(_) => {}
                }
                let Some(divided) = &divided else { continue };
                if divided.values().any(|count| *count == 0) || Instant::now() >= looks_at {
                    looks_at = Instant::now() + LOOKS_FOR_PARTITIONS;
                    if count(&client, divided).await.is_ok_and(|counts| counts != *divided) {
                        break;
                    }
                }
            }
            changed.store(true, Ordering::Release);
            news.notify_one();
        }
    }

    /// Tells the group, whose other members then get the partitions at once.
    pub async fn leave(&mut self) -> Result<()> {
        self.heartbeats = None;
        if self.member.is_empty() {
            return Ok(());
        }
        let request = Writer::new().string(&self.group).string(&self.member);
        self.member.clear();
        match self.client.on_coordinator(&self.group, OpCode::LeaveGroup, request, Duration::ZERO).await {
            Err(error) if !is_no_member(&error) => Err(error),
            _ => Ok(()),
        }
    }
}

fn millis(duration: Duration) -> i32 {
    i32::try_from(duration.as_millis()).unwrap_or(i32::MAX)
}

async fn count(client: &Client, topics: &Counts) -> Result<Counts> {
    let names: Vec<_> = topics.keys().map(String::as_str).collect();
    let found = client.metadata(&names).await?;
    let count = |topic: &String| found.topics.get(topic).map_or(0, |leaders| leaders.len() as i32);
    Ok(topics.keys().map(|topic| (topic.clone(), count(topic))).collect())
}

/// Deals the partitions of each topic out to the members that subscribe to it, one after the other.
fn divide(members: &[(String, Vec<String>)], partitions: &Counts) -> HashMap<String, Vec<TopicPartition>> {
    let mut shares: HashMap<_, _> = members.iter().map(|(member, _)| (member.clone(), Vec::new())).collect();
    let mut turns = members.iter().cycle();
    for (topic, count) in partitions {
        let name: Arc<str> = topic.as_str().into();
        for partition in 0..*count {
            // Somebody subscribes to it, or it would not be here.
            let next = turns.by_ref().take(members.len()).find(|(_, topics)| topics.contains(topic));
            if let Some(share) = next.and_then(|(member, _)| shares.get_mut(member)) {
                share.push(TopicPartition { topic: name.clone(), partition });
            }
        }
    }
    shares
}

// What the members of a group tell each other is in the format of Kafka's consumer protocol, version 0.

fn write_subscription(topics: &[String]) -> Result<Bytes> {
    let writer = Writer::new().i16(0).count16(topics.len());
    topics.iter().fold(writer, |writer, topic| writer.string(topic)).blob(Some(b"")).finish()
}

fn read_subscription(data: Option<Bytes>) -> Result<Vec<String>> {
    let Some(data) = data.filter(|data| !data.is_empty()) else { return Ok(Vec::new()) };
    let mut reader = Reader(data);
    reader.i16()?;
    (0..reader.count16(2)?).map(|_| reader.string()).collect()
}

fn write_assignment(partitions: &[TopicPartition]) -> Result<Bytes> {
    let mut by_topic = BTreeMap::<_, Vec<_>>::new();
    for TopicPartition { topic, partition } in partitions {
        by_topic.entry(topic).or_default().push(*partition);
    }
    let mut writer = Writer::new().i16(0).count16(by_topic.len());
    for (topic, numbers) in by_topic {
        writer = numbers.iter().fold(writer.string(topic).count32(numbers.len()), |writer, n| writer.i32(*n));
    }
    writer.blob(Some(b"")).finish()
}

fn read_assignment(data: Option<Bytes>) -> Result<Vec<TopicPartition>> {
    let mut assigned = Vec::new();
    let Some(data) = data.filter(|data| !data.is_empty()) else { return Ok(assigned) };
    let mut reader = Reader(data);
    reader.i16()?;
    for _ in 0..reader.count16(6)? {
        let topic: Arc<str> = reader.string()?.into();
        for _ in 0..reader.count32(4)? {
            assigned.push(TopicPartition { topic: topic.clone(), partition: reader.i32()? });
        }
    }
    Ok(assigned)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn member(id: &str, topics: &[&str]) -> (String, Vec<String>) {
        (id.into(), topics.iter().map(|topic| (*topic).into()).collect())
    }

    #[test]
    fn subscriptions_and_assignments_come_back() {
        let topics = vec!["b".to_owned(), "a".to_owned()];
        assert_eq!(read_subscription(Some(write_subscription(&topics).unwrap())).unwrap(), topics);
        let [a0, b1, a2] = [("a", 0), ("b", 1), ("a", 2)].map(|(topic, p)| TopicPartition::new(topic, p));
        let written = write_assignment(&[a0.clone(), b1.clone(), a2.clone()]).unwrap();
        assert_eq!(read_assignment(Some(written)).unwrap(), [a0, a2, b1]);
        assert_eq!(read_assignment(Some(write_assignment(&[]).unwrap())).unwrap(), []);
        assert_eq!(read_assignment(None).unwrap(), []);
        // What the other clients write for the same, so that members of all of them can be in one group.
        let written = write_assignment(&[TopicPartition::new("a", 1)]).unwrap();
        assert_eq!(written, &b"\0\0\0\x01\0\x01a\0\0\0\x01\0\0\0\x01\0\0\0\0"[..]);
    }

    #[test]
    fn partitions_go_to_those_who_subscribe_in_equal_shares() {
        let members = ["m1", "m2", "m3"].map(|id| member(id, &["a"]));
        let shares = divide(&members, &Counts::from([("a".into(), 7)]));
        let mut sizes: Vec<_> = shares.values().map(Vec::len).collect();
        sizes.sort_unstable();
        assert_eq!(sizes, [2, 2, 3]);

        let members = [member("m1", &["a", "b"]), member("m2", &["a"]), member("m3", &["b"]), member("m4", &[])];
        let shares = divide(&members, &Counts::from([("a".into(), 3), ("b".into(), 3)]));
        let mut all: Vec<_> = shares.values().flatten().map(TopicPartition::to_string).collect();
        all.sort_unstable();
        assert_eq!(all, ["a-0", "a-1", "a-2", "b-0", "b-1", "b-2"]);
        assert!(shares["m2"].iter().all(|partition| &*partition.topic == "a"));
        assert!(shares["m3"].iter().all(|partition| &*partition.topic == "b"));
        assert!(shares["m4"].is_empty());
    }
}
