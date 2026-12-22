# KRaft Consensus

Raft-based consensus for ZooKeeper-free operation.

## Overview

KRaft (Kafka Raft) provides:
- No ZooKeeper dependency
- Metadata stored in Surgewave topics
- Faster controller failover
- Simpler operations

## Configuration

```json
{
  "Surgewave": {
    "RaftElectionTimeoutMinMs": 150,
    "RaftElectionTimeoutMaxMs": 300,
    "RaftHeartbeatIntervalMs": 50
  }
}
```

## How It Works

```mermaid
flowchart TB
  subgraph Raft["Raft Cluster"]
    L["Leader (Voter)<br/>handles all writes"]
    F1["Follower (Voter)"]
    F2["Follower (Voter)"]
    L -->|AppendEntries| F1
    L -->|AppendEntries| F2
  end
```

## APIs

| API | Key | Description |
|-----|-----|-------------|
| DescribeQuorum | 55 | Query quorum state |
| AddRaftVoter | 80 | Add a voter |
| RemoveRaftVoter | 81 | Remove a voter |
| UpdateRaftVoter | 82 | Change a voter's endpoints |

These are what an admin client asks of the quorum. The brokers elect the leader and replicate the metadata log in
Surgewave's own protocol on the replication port; Kafka's Vote, BeginQuorumEpoch, EndQuorumEpoch and FetchSnapshot
are not taken, so a Kafka controller cannot join.

### Describing the quorum

`DescribeQuorum` is answered by every broker with what the leader of the metadata log knows: the leader, its term,
the high watermark, and for each voter and observer how much of the log it holds and when the leader last heard
from it. A broker that does not lead asks the leader. Kafka's own tool reads it:

```bash
kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --status
kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --replication
```

The leader pushes the log, so "last fetch" is the last time a node answered the leader, and "last caught up" the
last time it held everything the leader had when it sent. A node the leader has not heard from in its term is
reported with offset -1. The voters' endpoint is the replication port (`REPLICATION://host:port`); the nodes have
no directory id. While no leader answers, the partition's error is `NOT_LEADER_OR_FOLLOWER`.

## Leader Election

1. **Election Timeout** - Follower becomes candidate
2. **Request Votes** - Candidate requests votes
3. **Majority Wins** - First to majority becomes leader
4. **Heartbeats** - Leader sends periodic heartbeats

```
Term 1: Broker1 is leader
        ↓ (Broker1 fails)
Term 2: Broker2 wins election
        ↓ (Broker1 returns as follower)
```

The election timeout measures the leader's silence. A follower's timer starts anew when it has answered a request
of its leader, not when the request arrived: while the follower applies and writes the entries the leader waits
for it and sends it nothing new, so that time is not silence. For as long, the follower gives no pre-vote either.
A follower that campaigns logs how long ago the leader's last request arrived, how long its last answer took and
how many requests are under way; a follower and a leader warn where an answer took longer than
`RaftElectionTimeoutMinMs`. The follower's warning says where the time went: waiting for the node's lock, under it,
applying the entries, saving the term, and waiting for the log to be on disk.

A follower answers only once the entries are flushed to its disk, since the leader counts the answer towards the
commit. On a disk that many processes flush at once that flush alone was measured at 100 to 900 ms for a single
entry, with nothing waiting in the node itself. It costs no election, but it is the time a commit takes: the
metadata log belongs on a disk whose flush is fast, and warnings that name the disk mean it is not.

## Broker Registration

Brokers register with controller:

```
1. BrokerRegistration (API 62)
   - BrokerId, Rack, Endpoints
2. BrokerHeartbeat (API 63)
   - Periodic liveness signal
3. Controller updates metadata
```

## Configuration Options

| Setting | Default | Description |
|---------|---------|-------------|
| `RaftElectionTimeoutMinMs` | 150 | Min election timeout |
| `RaftElectionTimeoutMaxMs` | 300 | Max election timeout |
| `RaftHeartbeatIntervalMs` | 50 | Heartbeat interval |
| `RaftIsolationTimeoutMs` | 10000 | How long a controller that reaches no majority stays in office |
| `RaftVoterChangeTimeoutMs` | 30000 | How long a change of the voters may take where the request names no time |
| `RaftConnectTimeoutMs` | 3000 | How long a node tries to connect to another one of the quorum |
| `RaftRequestTimeoutMs` | 5000 | How long one attempt of a request between nodes may take |
| `RaftSnapshotEntries` | 10000 | How many applied entries lie between two snapshots of the metadata; 0 takes none and keeps the whole log |
| `RaftSnapshotRetainedEntries` | 1000 | How many of the entries a snapshot covers stay in the log |
| `RaftDataDirectory` | `<DataDirectory>/raft` | Raft log storage |
| `ProcessRoles` | broker,controller | What this node does |
| `ControllerQuorumVoters` | *(empty)* | Nodes that vote, as `id@host:port` |

## Roles and the Controller Quorum

By default every node runs in **combined mode** — it is both a broker and a controller, and
every broker votes on metadata. That is the right shape for a single broker, for an embedded
host, and for a small cluster.

The quorum then grows with the cluster, and a metadata write waits for a majority of *all*
brokers. To keep it fixed, name the voters:

```json
{
  "Surgewave": {
    "ProcessRoles": "broker",
    "ControllerQuorumVoters": "1@controller-1:9093,2@controller-2:9093,3@controller-3:9093"
  }
}
```

Nodes 1, 2 and 3 carry `"ProcessRoles": "broker,controller"` (or `"controller"` alone for
dedicated controllers). Every other broker sets `"ProcessRoles": "broker"` and becomes an
**observer**: it receives and serves the metadata log but does not vote, so adding brokers no
longer makes metadata writes slower.

A node that has the controller role and is not named in `ControllerQuorumVoters` waits to be
added: it is an observer until the voters are changed to include it, which is how a broker
joins the quorum of a running cluster — see [voter changes](../raft/voter-changes.md).

`ControllerQuorumVoters` and `ClusterNodes` answer different questions and neither derives from
the other — cluster nodes say who exists, the voter list says who decides. They are checked
against each other at startup: a voter no broker knows about is rejected, because it would be
counted towards the majority and never answer.

A broker that is not in the quorum cannot work out where the quorum is from having been part
of it, so the configured list is how it makes first contact: it tries the voters in turn, and
once it is replicating it follows the leader the metadata log itself reports. The configured
list therefore only has to be good enough to reach the quorum once — a list that has gone
stale is survivable rather than fatal. A broker configured with a quorum and nothing else
still joins; `ClusterNodes` is not required for it.

The exception is a cluster starting for the first time, where there is no log to learn from
and the configured list is the whole truth. If every voter has been tried and none answered,
Surgewave logs an error naming the endpoints, so a mistyped list does not look like a network
problem.

Prefer an odd number of voters. Four voters need three to agree, exactly as five do, so the
fourth adds a node that can fail without adding a failure the quorum survives; Surgewave logs
a warning for an even count rather than refusing it, since it is a legitimate intermediate
state during a rolling change.

The voters are changed on a running cluster with Kafka's `AddRaftVoter` and `RemoveRaftVoter`
(KIP-853), one voter at a time — `kafka-metadata-quorum.sh add-controller` and
`remove-controller`. The new voter set is an entry of the metadata log; once the log names the
voters it wins over the configured list on every node. See
[Changing the voters of the metadata log](../raft/voter-changes.md).

## Raft Log

Every node keeps the metadata log on its own disk, under `RaftDataDirectory`:

```
raft/
├── raft-log.bin                      the entries, each with a checksum
├── raft-state.json                   the term and the vote
└── snapshots/
    ├── snapshot-<index>-<term>.bin   the metadata up to that entry
    └── snapshot-<index>-<term>.bin   the one before it
```

### Snapshots

A snapshot says what the entries up to one of them say: the brokers and which of them are fenced, the topics with
their partitions, replicas and configs, the groups' configs, the cluster's id, and the voters where the log names
them. It takes the place of those entries, on disk and in memory, so the log does not grow for as long as the cluster
lives and a start does not read all of it.

Every node, leader or not, takes its own once it has applied `RaftSnapshotEntries` entries since the last one. It is
made in the background from the snapshot before it and the entries since; the log is cut when the snapshot is on
disk. The last `RaftSnapshotRetainedEntries` entries stay, so that a node that is no further behind is sent those.

A node that needs an entry the leader's log does not hold any more is sent the leader's snapshot, in pieces of 1 MiB,
and then the entries behind it. That is a node that was away for long, and one that joins a cluster. It ends up as if
it had applied the entries: it takes over and follows its partitions, deletes what it holds of a topic that was deleted
meanwhile, and lets go of a partition it was taken out of. A snapshot names the last 10,000 deleted topics; data of a
topic that was deleted before those stays on the disk of a broker that was away for it, and is not served.

A node whose log was cut and whose snapshot is missing or damaged does not start, since it cannot know what is
missing. Remove its `RaftDataDirectory` and start it again to have the leader send it everything. Do that on one node
at a time and only while the others have a majority: a voter without its log has forgotten how it voted.

A log that was cut cannot be read by Surgewave 0.7 or older, and those versions cannot be sent a snapshot. Upgrade
every node before the log grows past `RaftSnapshotEntries`, or set that to 0 until all are upgraded.

## Quorum Operations

```bash
# View quorum state
surgewave cluster status

# Output:
# Cluster ID: surgewave-cluster
# Controller: Broker 1
# Quorum:
#   Leader: 1 (epoch: 5)
#   Voters: [1, 2, 3]
#   Observers: []
```

## Failure Scenarios

### Leader Failure

1. Followers detect missing heartbeats
2. Election timeout triggers
3. New leader elected (majority quorum)
4. Clients redirect to new leader

### Network Partition

```
[Broker1] | [Broker2, Broker3]
          |
   Minority │ Majority
   (steps down) (elects new leader)
```

Minority partition cannot elect leader (no quorum).

## Exponential Backoff

RPC retries use exponential backoff:

```
Attempt 1: 100ms
Attempt 2: 200ms
Attempt 3: 400ms
...
Max: 5000ms
```

## Monitoring

| Metric | Description |
|--------|-------------|
| `surgewave_raft_term` | Current raft term |
| `surgewave_raft_leader` | Current leader ID |
| `surgewave_raft_elections_total` | Election count |
| `surgewave_raft_log_end_offset` | Log end offset |

## Best Practices

1. **Odd number of voters** - 3 or 5 for clean majority
2. **Low latency network** - Election timeouts depend on RTT
3. **Persistent storage** - SSDs for raft log
4. **Monitor elections** - Frequent elections indicate issues

## Next Steps

- [Failover](failover.md) - Failure handling
- [Replication](replication.md) - Data replication
