# Replication

Partition data replication across brokers.

## Overview

Each partition has:
- **One Leader** - Handles all reads/writes
- **N-1 Followers** - Replicate from leader
- **ISR (In-Sync Replicas)** - Up-to-date replicas

## How It Works

```mermaid
flowchart LR
  Producer --> Leader
  Leader --> Follower1[Follower 1]
  Leader --> Follower2[Follower 2]
  Leader -->|or Follower with rack awareness| Consumer
```

## Configuration

### Topic Replication

```bash
# Create with replication
surgewave topics create events --partitions 6 --replication-factor 3

# Describe replicas
surgewave topics describe events
```

### Broker Settings

```json
{
  "Surgewave": {
    "DefaultReplicationFactor": 3,
    "MinInSyncReplicas": 2,
    "ReplicaLagTimeMaxMs": 30000,
    "ReplicaLagMaxMessages": 10000,
    "ReplicaFetchMaxBytes": 1048576,
    "ReplicaFetchWaitMaxMs": 500
  }
}
```

A follower fetches from the leader without a pause. A fetch that finds nothing stays at the leader until a record is
appended or `ReplicaFetchWaitMaxMs` has passed, so a record reaches the followers as it is written, and with
`acks=all` a producer waits for the followers and not for their next round. A leader that does not answer within
30 seconds past that wait is asked again over a new connection. Both `ReplicaFetch…` settings are read at the start of
the broker.

## ISR Management

Replicas stay in ISR if:
1. They have fetched from the leader within `ReplicaLagTimeMaxMs`
2. They are no more than `ReplicaLagMaxMessages` behind it, or have been for less than 10 seconds

```
ISR = {Broker1, Broker2, Broker3}

If Broker3 falls behind:
ISR = {Broker1, Broker2}  (shrunk after grace period)

When Broker3 catches up:
ISR = {Broker1, Broker2, Broker3}  (expanded)
```

A follower has caught up once it has every record up to the high watermark. While it is on its way there, the high
watermark waits for it, so that it is not left behind again by the records that are written meanwhile. A follower that
stops fetching is no longer waited for after `ReplicaLagTimeMaxMs`.

## High Watermark

Consumers only read up to the high watermark — the highest offset replicated
to every in-sync replica. Offsets above the watermark exist on the leader but
are not yet visible to consumers.

| Replica    | 0 | 1 | 2 | 3 | 4 | 5 | 6 | 7 | 8 |
|------------|---|---|---|---|---|---|---|---|---|
| Leader     | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| Follower 1 | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |   |   |
| Follower 2 | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |   |   |   |

High watermark = **offset 6**. Every replica has fully committed offsets
0-5, so HW points one past the last universally committed offset (Kafka
convention: HW is the first offset not yet considered committed; consumers
read everything strictly below it). Follower 2 lags by one record; offsets
7-8 exist on the leader only.

What a consumer gets is bounded by it on every protocol: a fetch, the end of a partition (`ListOffsets` with
"latest"), the search for a timestamp and the lag of a group. With `read_committed` the end is the first offset of the
oldest open transaction, where that is lower. A partition with one replica, or whose other replicas are all out of the
ISR, has its high watermark at the end of the leader's log.

Retention, compaction and `DeleteRecords` do not go past the high watermark either.

A broker that takes a partition over does not know the high watermark until the other in-sync replicas have fetched
from it. Until then it serves what it knew as a follower and answers a question for the end with
`OFFSET_NOT_AVAILABLE` (`LEADER_NOT_AVAILABLE` for clients before `ListOffsets` version 5), which clients repeat; the
native protocol waits up to five seconds. This takes about as long as one fetch of the followers.

## What a Partition Keeps Next to Its Segments

| File | Content |
|------|---------|
| `leader-epochs` | The offset each leader's records begin at. A follower finds with it where its log and the leader's part |
| `high-watermark` | How far the replicas were |
| `producers` | The last five batches of each idempotent producer and the open and aborted transactions |

The last two are saved when the broker stops and every ten seconds, or every five minutes on a broker without a
cluster; `producers` also at the end of each segment. They are the broker's own: a backup or a move does not need them. Without `producers` the broker reads the last two
segments instead, and does not know the producers and aborted transactions of the ones before.

## Acknowledgments

| acks | Durability | Latency |
|------|------------|---------|
| 0 | None | Lowest |
| 1 | Leader only | Low |
| all | All ISR | Highest |

```csharp
var producer = new SurgewaveProducer<string, string>(options =>
{
    options.Acks = Acks.All;  // Wait for all ISR
});
```

## Rack Awareness

Place replicas across racks:

```json
{
  "Surgewave": {
    "BrokerId": 1,
    "Rack": "rack-a"
  }
}
```

Surgewave ensures replicas spread across racks when possible.

### Consumers in the leader's rack

A consumer reads from a partition's leader. In a cluster across availability zones, a consumer in another zone than
the leader costs latency and, with most cloud providers, a fee for every byte. The server-side assignor `rack-aware`
gives a partition to a member in the rack of its leader. It takes a consumer that names its rack and speaks the
KIP-848 protocol:

```properties
group.protocol=consumer
group.remote.assignor=rack-aware
client.rack=rack-a
```

- A group has one assignor: the one most of its members ask for. With as many votes for another, the one in use stays.
- The partitions stay balanced: no two members with the same subscriptions differ by more than one. Of the assignments
  as balanced as that, it takes one with the most partitions read in their own rack. Where a rack has fewer members
  than its share of the leaders, some of its partitions are read from elsewhere.
- The leader is the preferred one, the first of the partition's replicas. A broker that restarts does not rebalance
  the group; a reassignment that moves a partition's first replica to another rack does.
- A member without `client.rack` takes part and gets what is left over.
- Without any racks it assigns as `uniform` does.

It is not the default: a group uses `range` unless it asks for another. Surgewave does not serve fetches from
followers (KIP-392), so a replica in the member's rack counts only for a partition that has to move and whose
leader's rack has no room.

## Reassignment

A reassignment moves a partition to other brokers. It is a change of the partition's replicas in the metadata log, so
every broker knows of it, it survives a restart, and a new controller carries it on:

1. The controller writes the union of the old and the new replicas, and which of them are being added and removed.
   The brokers that come in start to fetch from the leader.
2. Once every new replica is in the in-sync set, the controller writes the new replicas alone. If the leader is one of
   those that go, a new replica takes over first, so the partition always has a leader.
3. A broker that is no replica any more stops replicating the partition at once, and deletes its log a minute later.

```bash
# Generate a plan, execute it, and follow it
surgewave partitions reassign --generate --topics my-topic --brokers 1,2,3
surgewave partitions reassign --execute --file plan.json
surgewave partitions reassign --verify --file plan.json
```

Kafka's `kafka-reassign-partitions.sh` works as well, `--cancel` included: a partition whose move is cancelled goes back
to the replicas it had. The request has to reach the controller; another broker answers `NOT_CONTROLLER`, and Kafka's
clients then ask the controller themselves. A plan that names an unknown broker, or a broker twice, is refused with
`INVALID_REPLICA_ASSIGNMENT`. A broker that runs alone answers as a cluster of one: the only valid target is itself.

A move waits for as long as a new replica does not catch up, for example because its broker is down. It can be
cancelled, or replaced by another move, at any time.

## Throttling

Replication is **not** throttled. `ReassignmentThrottleBytesPerSec` is read, but no code limits the traffic of a move
by it; Kafka's `leader.replication.throttled.replicas` and `follower.replication.throttled.replicas` are refused when
they are set, and their removal, which `kafka-reassign-partitions.sh --verify` asks for, is accepted.
`ReassignmentMaxConcurrent` limits how many partitions one automatic rebalance moves.

## Monitoring

| Metric | Description |
|--------|-------------|
| `surgewave_isr_shrinks_total` | ISR shrink events |
| `surgewave_isr_expands_total` | ISR expand events |
| `surgewave_under_replicated_partitions` | Under-replicated count |
| `surgewave_replica_lag_messages` | Follower message lag |
| `surgewave_replica_lag_ms` | Follower time lag |

## Best Practices

1. **Use replication factor 3** - Tolerate 1 broker failure
2. **Set min.insync.replicas 2** - Require 2 replicas for writes
3. **Monitor ISR** - Watch for under-replication
4. **Use racks** - Spread replicas across failure domains

## Next Steps

- [KRaft](raft.md) - Consensus protocol
- [Failover](failover.md) - Leader election
