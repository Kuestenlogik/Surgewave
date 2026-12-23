# Failover

Automatic failure detection and recovery.

## Leader Election

When partition leader fails:

1. **Detection** - Controller detects broker failure
2. **Selection** - Choose new leader from ISR
3. **Notification** - Update metadata, notify clients
4. **Recovery** - Clients connect to new leader

```
Before: Topic-0 Leader = Broker1 (ISR: 1,2,3)
        ↓ Broker1 fails
After:  Topic-0 Leader = Broker2 (ISR: 2,3)
```

## Detection

### Heartbeat Monitoring

```json
{
  "Surgewave": {
    "HeartbeatIntervalMs": 3000,
    "HeartbeatTimeoutMs": 10000,
    "MaxHeartbeatFailures": 3
  }
}
```

Broker marked failed after:
- `HeartbeatTimeoutMs` without heartbeat, OR
- `MaxHeartbeatFailures` consecutive failures

### Broker Session

Each broker sends the controller a heartbeat every `HeartbeatIntervalMs`. A broker the controller has not heard from
for `BrokerSessionTimeoutMs` is fenced: the controller writes that to the metadata log, every broker learns it from
there, and DescribeCluster names the broker only to a client that asks for fenced brokers. Its next heartbeat
unfences it, once it has been fenced for `BrokerMinFencedDwellMs`.

A fenced broker is not part of the serving cluster, as in Kafka: Metadata does not name it, it is elected for
nothing, and the controller elects another in-sync replica for what it leads — where there is none, the partition
has no leader until the broker is unfenced. The replicas of a new topic are placed on unfenced brokers; a fenced
one gets a replica only where the unfenced do not carry the replication factor, and never the first, which leads.
A broker that starts is fenced until the controller has heard that it applied its own registration, and reports
ready only then; so is a broker that restarts, which loses what it led when its new registration is applied, and
a broker the cluster knows from `ClusterNodes` alone. A replica assignment of the client's that names a fenced
broker first is taken, and the partition is led by the first of its replicas that is not fenced; an assignment
with a partition whose replicas are all fenced is refused with `INVALID_REPLICA_ASSIGNMENT`. While every broker is
fenced, a new topic is refused with `INVALID_REPLICATION_FACTOR`.

What a client is routed by (Kafka Metadata, the native metadata, gRPC `GetMetadata`) leaves fenced brokers out. What an
operator looks at names them and says so: `surgewave cluster nodes` shows `Fenced`, gRPC `ListBrokers` has
`is_alive` and `is_fenced`. A balance plan moves nothing onto a fenced broker and leaves the partitions it holds where
they are; a decommission or a higher replication factor takes one only where there is no other.

The failure detector and the session are two mechanisms on purpose. The detector notices a broker whose connection is
gone within seconds and moves its leaderships; the session notices one that answers on its connection and still does
not follow the metadata log. Either is enough for a broker to lose what it leads.

```json
{
  "Surgewave": {
    "BrokerSessionTimeoutMs": 20000,
    "BrokerMinFencedDwellMs": 6000
  }
}
```

### Failed Log Directory

A broker whose log directory fails stays up and reports it to the controller with its heartbeats. The controller moves
what the broker leads to another in-sync replica and takes it out of the other partitions' ISR. A partition without
another in-sync replica has no leader until the broker is restarted with a working directory, unless the topic allows an
unclean election. While the directory is offline the broker is elected for nothing, and new topics are placed on it only
where the other brokers do not carry the replication factor.

### Stalled Broker

A broker may answer its heartbeats and serve nobody. The controller infers that from the ISRs: a follower that is in
sync with none of its leaders while others keep up with them, or a leader none of whose followers is in sync while they
keep up with other leaders. A replica leaves an ISR only where there is traffic it does not catch up with, so a quiet
partition says nothing against anyone. When the state has lasted for `BrokerSessionTimeoutMs`, the controller logs a
warning and passes the broker over for new leaderships and new replicas, while there is another broker for them. The
broker keeps what it leads and is taken back as soon as one of its replicas is in sync. Two brokers that do not get on
with each other and share partitions with nobody else are no evidence against either.

### Session Timeout

Consumer groups use session timeout:

```csharp
var consumer = new SurgewaveConsumer<string, string>(options =>
{
    options.SessionTimeoutMs = 10000;
    options.HeartbeatIntervalMs = 3000;
});
```

## Leader Election Types

### Preferred Leader

Elect the preferred (first) replica:

```bash
surgewave partitions elect-leader --topic my-topic
surgewave partitions elect-leader --all
```

Any broker takes the request and hands it to the controller. Where the preferred replica leads already, the election is
not needed; where it is not in sync or its broker is not available, the partition keeps its leader and the command says
so and ends with exit code 1.

### When the last in-sync replica fails

A partition whose leader fails is led by another in-sync replica. When the failed broker was the only in-sync
replica, no other replica is known to hold everything the partition acknowledged, and the controller elects none:
the partition has no leader, the failed broker stays in its ISR, and clients are answered `LEADER_NOT_AVAILABLE`
until that broker is back. It is then elected again, with nothing lost. This is what Kafka does.

### When the old leader comes back

A leader that fails may have records that no other replica had fetched yet. When it is back, it follows the new leader:
it asks up to where the records of its last leader epoch go in the new leader's log, drops what it has past that, and
fetches the rest. So all replicas hold the same records at the same offsets. A dropped record was never shown to a
consumer and never acknowledged to a producer with `acks=all`; with `acks=1` it was, which is what that setting
risks.

Where the new leader has already deleted what the returning broker is missing, the broker's log goes on at the
leader's first offset. Records deleted at the leader are deleted at the followers too.

The new leader knows the producers and the transactions of the partition from the records it copied: a batch that a
producer sends again after the change is recognized, and records of aborted transactions stay hidden.

### Unclean Leader

An unclean election lets a live replica that is not in sync lead such a partition. What the in-sync replica had
acknowledged and this replica had not fetched is lost, also from the replicas that have it: they drop it when they
follow the new leader, which becomes the whole ISR. It happens only
where it is asked for:

- for a topic, with the topic config `unclean.leader.election.enable=true`: the controller then elects a live replica
  by itself when the last in-sync replica fails;
- for every topic that does not set it, with the broker setting `UncleanLeaderElectionEnable=true` (default `false`).
  The active controller's setting decides, so give every broker that can be the controller the same one;
- for single partitions without a live leader, with an election of the unclean type:

```bash
surgewave partitions elect-leader --topic my-topic --partitions 0 --election-type unclean

# or with Kafka's own tool
kafka-leader-election.sh --bootstrap-server localhost:9092 \
  --election-type unclean --topic my-topic --partition 0
```

Only use when availability > consistency.

## Graceful Shutdown

Controller coordinates shutdown:

1. Broker sends ControlledShutdown request
2. Controller moves leaders away
3. Broker leaves cluster cleanly

```bash
# Broker initiates graceful shutdown
SIGTERM to broker process
```

Configuration:

```json
{
  "Surgewave": {
    "ShutdownTimeoutSeconds": 30
  }
}
```

## Client Handling

### Producer Failover

```csharp
var producer = new SurgewaveProducer<string, string>(options =>
{
    options.Retries = 3;
    options.RetryBackoffMs = 100;
});

try
{
    await producer.ProduceAsync("topic", "key", "value");
}
catch (NotLeaderException)
{
    // Retry will redirect to new leader
}
```

### Consumer Failover

Consumer group automatically rebalances:

```
Before: Consumer1 → Partitions 0,1
        Consumer2 → Partitions 2,3
        ↓ Consumer1 fails
After:  Consumer2 → Partitions 0,1,2,3
```

## Controller Failover

When controller fails:

1. KRaft triggers new election
2. New controller elected by majority
3. Metadata recovered from log
4. Brokers register with new controller

```
Controller (Broker1) fails
    ↓
Election: Broker2 wins
    ↓
Broker2 becomes controller
```

## Recovery Scenarios

### Single Broker Failure

| Condition | Action |
|-----------|--------|
| ISR > min.insync | Leader elected from ISR |
| ISR = min.insync | Writes blocked if leader fails |
| ISR < min.insync | Writes already blocked |

### Minority Partition

Network partition isolating minority:

```
[Broker1] | [Broker2, Broker3]
   ↓           ↓
 Isolated    Majority continues
 (read-only)
```

### Full Cluster Restart

1. Start brokers in any order
2. Wait for quorum (majority)
3. Controller elected
4. Metadata recovered
5. Leaders assigned

## Monitoring

| Metric | Description |
|--------|-------------|
| `surgewave_offline_partitions` | Partitions without leader |
| `surgewave_under_replicated_partitions` | Under-replicated count |
| `surgewave_active_controller` | Controller broker ID |
| `surgewave_leader_elections_total` | Total leader elections |

## CLI Commands

```bash
# Check cluster health
surgewave cluster status

# Check for offline partitions
surgewave topics describe my-topic

# Force leader election
surgewave partitions elect-leader --topic my-topic --partitions 0
```

## Best Practices

1. **3+ brokers** - Tolerate single failure
2. **min.insync.replicas = 2** - Require majority for writes
3. **Monitor offline partitions** - Alert immediately
4. **Test failover** - Regular chaos testing
5. **Graceful shutdown** - Use SIGTERM, not SIGKILL

## Next Steps

- [Security](../security/index.md) - Authentication and authorization
- [Monitoring](../monitoring/index.md) - Observability
