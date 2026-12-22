# Changing the voters of the metadata log

The voters of the metadata log are changed in the running cluster, one at a time, with Kafka's requests
`AddRaftVoter` (80), `RemoveRaftVoter` (81) and `UpdateRaftVoter` (82) from KIP-853 — and so with Kafka's tool:

```bash
# on the controller to add: the tool reads its node id, listener and directory id from its properties
kafka-metadata-quorum.sh --bootstrap-server broker:9092 --command-config controller.properties add-controller

kafka-metadata-quorum.sh --bootstrap-server broker:9092 remove-controller \
  --controller-id 3 --controller-directory-id AAAAAAAAAAAAAAAAAAAAAA

kafka-metadata-quorum.sh --bootstrap-server broker:9092 describe --status
```

Any broker takes the request; it hands it to the leader of the log, which makes the change and answers when the new
voter set is committed.

## Adding a broker that was never a voter

1. Start the broker with the settings of a voter-to-be: the controller role (`ProcessRoles` is `broker,controller`
   unless set otherwise) and `ControllerQuorumVoters` naming the voters there are, not itself. It registers with the
   controller, follows the metadata log as an observer, and has no vote.
2. Add it, at any broker: `surgewave cluster raft add-voter <node-id>`, `POST /v3/quorum/voters`, or Kafka's
   `add-controller`. The leader waits until the broker holds all it had when the request came, and writes the new
   voter set.
3. Nothing else: from the entry on the broker goes by the voters of its log, which name it, and its settings may
   stay as they were. A restart does not change that.

A broker that is never to vote says `ProcessRoles: broker`.

## What a change is

The voter set is an entry of the metadata log (`MetadataCommandType.VoterChange`) that names every voter with its
directory id and endpoints. A node goes by the newest voter set in its log from the moment it holds the entry,
committed or not, and falls back to the one before when the entry is cut off — the single-server change of the Raft
dissertation (Ongaro 2014, §4.1), which is also how KRaft does it. Until the log names voters they are those of
`ControllerQuorumVoters`; from then on the log wins, on every node and across restarts, and the setting is only how a
node finds the quorum the first time.

[A snapshot of the log](../clustering/raft.md#snapshots) names the voters by the entries it covers, so a node whose
log no longer holds the entry that named them goes by those, and falls back to them where an entry behind the snapshot
is cut off.

The rules the leader keeps:

- **One voter per change.** Two voter sets that differ by one node always share a voter in every majority, so there
  is no moment with two leaders.
- **One change at a time.** A change is refused while the one before is not committed.
- **Not before the leader has committed in its term.** A new leader may hold a voter set of an earlier term that it
  cannot know to be committed; only once an entry of its own term is committed does it know which voters it is
  changing. Every leader writes such an entry when it takes office.
- **A node is added once it has caught up.** The node to add follows the log as an observer first — started with
  `ControllerQuorumVoters` naming the existing voters, not itself. It gets its vote when it holds all the leader
  had when the request came, so a voter that is far behind never holds up commits.
- **A leader that removes itself** commits the new voter set without counting itself and steps down when it is
  committed, whether or not the request still waits for it; one of the others takes over.
- **A node that was removed** follows the log as an observer. Until it has heard of its removal it may campaign:
  it lacks the entry that removed it, which a majority of the voters holds, so its log is behind theirs and it gets
  no vote. Whether a candidate is a voter is not asked, as in KRaft — the node asked may hold the older voter set.
- **A node gives its vote whether or not it is a voter by its own log.** A node that was added while it could not be
  reached goes by the voters before its addition, and the others may need its vote before a leader has sent it the
  entry that adds it. A candidate asks the voters of its own log and counts no other answer, so the vote of a node
  that is no voter decides nothing.

## What a client is answered

| Outcome | Kafka's error |
|---------|---------------|
| The new voter set is committed | none |
| The node to add votes already | `DUPLICATE_VOTER` (126) |
| The node to remove or update does not vote, or votes with another directory id | `VOTER_NOT_FOUND` (127) |
| The leader has not committed in its term yet, another change is not committed, the node to add did not catch up or does not follow the log, or the new voter set was not committed in time | `REQUEST_TIMED_OUT` (7) |
| No leader took the request | `NOT_LEADER_OR_FOLLOWER` (6) |
| The request is for another cluster | `INCONSISTENT_CLUSTER_ID` (104) |
| A negative node id, no listener, or the removal of the last voter | `INVALID_REQUEST` (42) |

A change that timed out after the leader wrote it may still commit; `describe --status` says what the voters are.
`AddRaftVoter` carries its own timeout. `RemoveRaftVoter` and `UpdateRaftVoter` carry none and get
`RaftVoterChangeTimeoutMs` (30 s). `AddRaftVoter` version 1 with `AckWhenCommitted = false` is answered once the
leader has written the new voter set.

`AddRaftVoter` is advertised in versions 0 to 1 and `RemoveRaftVoter` in version 0, as Kafka 4.2. `UpdateRaftVoter`
is a controller's request to the leader and is on Kafka's controller listener alone; Surgewave does not advertise it
to clients either.

## Over gRPC, REST and the CLI

Beside Kafka's requests the quorum is described and changed with three calls of `ClusterService` (#343), each with
its REST form, on every broker; a broker that does not lead hands the request to the leader as it does Kafka's.

| gRPC | REST | CLI |
|------|------|-----|
| `DescribeQuorum` | `GET /v3/quorum` | `surgewave cluster raft`, `surgewave cluster status` |
| `AddRaftVoter` | `POST /v3/quorum/voters` | `surgewave cluster raft add-voter <node-id>` |
| `RemoveRaftVoter` | `DELETE /v3/quorum/voters/{node_id}` | `surgewave cluster raft remove-voter <node-id>` |

Each path is there below `/v3/clusters/{cluster_id}` as well. An addition names the node, and may name its
directory id (a UUID), its listeners, a timeout in milliseconds and `ack_when_committed`; with no listener named it
is the replication endpoint the cluster knows the broker by, and a node the cluster has no broker for is refused;
with no directory named it is the one the broker registered with.
A removal takes `directory_id` and `timeout_ms` as query parameters. The answer carries a status with the reasons
of the table above under the names of the gRPC API: `DUPLICATE_VOTER`, `VOTER_NOT_FOUND`, `REQUEST_TIMED_OUT`,
`INVALID_REQUEST`, and `NOT_LEADER_FOR_PARTITION` where no leader took the request. The calls go the way of Kafka's
requests from the handler on, so they make the same checks and are answered alike.

On a broker with the [MCP server](../ai/mcp-server.md) enabled they are the tools `cluster_describe_quorum`,
`cluster_add_raft_voter` and `cluster_remove_raft_voter`, which make these gRPC calls (#355).

## Rights and audit

On a broker with ACLs (`Surgewave:Security:AclEnabled`), describing the quorum takes `DESCRIBE` on the cluster and
changing its voters `ALTER`, as in Kafka; the cluster is the resource `kafka-cluster` of type `Cluster`. The right
is asked for before anything else of the request is looked at, the same way for every way in:

| Way in | Caller | Refused with |
|---|---|---|
| Kafka's `DescribeQuorum`, `AddRaftVoter`, `RemoveRaftVoter`, `UpdateRaftVoter` | the user of the connection, `User:anonymous` without one | `CLUSTER_AUTHORIZATION_FAILED` (31) |
| gRPC, REST, the MCP tools and `surgewave cluster raft` | the user the REST and gRPC authentication has established, `User:anonymous` without one | `ACL_DENIED` |

A broker without ACLs allows both, as it allows everything else. `UpdateRaftVoter` takes `ALTER` too, where Kafka
asks for `CLUSTER_ACTION`: Surgewave's brokers do not send it.

Every addition and removal that is asked for is an event of the audit log (`Surgewave:Audit:Enabled`), made,
refused or failed: `VoterAdded` or `VoterRemoved` on the resource `kafka-cluster`, with the principal, the address,
the client id of a Kafka request, the node, and how it ended (`outcome`: `Done`, `NotLeader`, `TimedOut`,
`DuplicateVoter`, `VoterNotFound`, `Invalid`, or the refusal). Describing the quorum is not recorded.

## Where Surgewave differs from KRaft

- **Directory ids.** A node's directory id is the id of its broker's log directory (`directory.id` in the
  `meta.properties` of the data directory), which the broker registers with; Surgewave has no metadata directory of
  its own. A node that is added with no directory named gets the one its broker registered with, and keeps the one
  it was added with. The voters of the configuration have no directory in the voter set: `describe` names them, and
  the observers, with the one they registered with. A removal that names a directory is held against the voter's —
  the voter set's, else the registered one — and refused with `VOTER_NOT_FOUND` where it is another; a removal with
  the zero id (`AAAAAAAAAAAAAAAAAAAAAA`) means the node whatever its directory. A broker with memory storage has a
  new directory id with every start. The voter set a description goes by is the leader's, which comes with the
  leader's answer: a broker that is asked may hold the entry of a change a moment after the leader has committed
  it, and named a voter that had just been added without its directory and endpoints.
- **Endpoints.** The log is replicated to a voter at the `REPLICATION` listener of its entry in the voter set, and
  at the endpoint its broker registered with where the entry names none — a voter of the configuration, an observer —
  or is not answered at. The two differ while a voter has moved and its entry does not say so yet. A request names
  the node it is for, and a node that gets one for another leaves it unanswered: an endpoint may have passed to
  another node since it was written down.
  The entry is kept true by the voter itself. As soon as a broker knows a leader after a start, before it has caught
  up with the metadata log, it tells the leader the directory and the replication endpoint it runs with; the leader
  holds them against the entry and writes a new one (`UpdateRaftVoter`) where the entry lacks the directory or names
  another endpoint — as the voters of the configuration do, which the first change writes into the log with neither.
  Where the entry says it already, where the node does not vote, and while the log names no voters, nothing is
  written. The other listeners of the entry are kept. A broker that no leader took it from says it again when the
  leadership has changed or after a pause of up to 30 s. An entry that names another directory than the node's stays
  as it is, and the node logs a warning: an update under another directory is refused with `VOTER_NOT_FOUND`, as a
  removal is, so that a node that starts under the id of a voter cannot take its vote. That is the broker with memory
  storage as well, whose directory is new with every start: remove and add it to give its entry the new one.
- **The log's format.** The voter set is Surgewave's own entry, not Kafka's `VotersRecord`, and the log is pushed to
  the nodes, not fetched by them. A Kafka controller cannot join this quorum; that is the mixed cluster of #339.
- **`kraft.version`.** There is no feature level to raise before voters can be changed.

## How it is held

`RaftVoterChangeTests` runs four nodes that reach each other in memory: an observer is added and votes on every node;
a voter is removed and the rest decide without it; a leader removes itself; a change that is not committed holds up
the next one and is cut off by a new leader on the other side of a broken link; a restarted node has the voters of
its log. `JavaClientClusterTests.KafkaMetadataQuorumRemovesAControllerAndAddsItAgain` runs Kafka's
`kafka-metadata-quorum.sh` against three brokers.

`ClusterQuorumServiceTests` holds what the gRPC calls hand on, refuse and answer, and that each has its REST form;
`QuorumOverRestAndCliTests` starts three brokers of the shipped binary and removes and adds a voter over REST and
with the CLI, each time at a broker that does not lead. Its second test starts a fourth broker that the three do not
know and that is no voter by its settings, adds it with the CLI at its own REST interface, and restarts it with the
same settings: the broker's log says both times that the voters are the four. Both tests read the directory ids
from the brokers' `meta.properties`: the description names every node with its own, a node added with none named
has its own in the voter set, and a removal that names another is refused.

`OwnVoterEntryTests` holds what is made of a voter's entry, `RaftVoterChangeTests` that an update is held against
the voter's directory, and the third test of `QuorumOverRestAndCliTests` restarts a voter of the configuration after
a change: its log says that it told the leader its directory and endpoint, and the description names it with both.
Its fourth test restarts a voter on another replication port while the settings and the voter set name the old one,
and then restarts the leader with the third voter down, which is ready only once it has reached the voter that moved.
`RaftTransportConnectionTests` holds which endpoint is dialled, and `RaftRequestBeforeStartTests` that a node leaves
a request for another node unanswered.

`QuorumAccessTests` holds the rights: what describing and changing take, that Kafka's requests and the gRPC API are
refused alike without them, before the leader is asked, and what the audit log is handed for a change that was
refused and for one that was made. `QuorumRightsAndAuditTests` starts the shipped broker with ACLs and the audit log
on: a caller with `DESCRIBE` has the quorum described over REST, its removal of a voter is refused, and the refusal
is read back from the audit log. `EveryRpcHasItsHttpFormTests` holds that every call of the gRPC API has its REST
form.

`RaftVoterChangeChaosTests` runs five nodes in a `RaftChaosQuorum` (see [chaos testing](../testing/chaos-testing.md)),
under a load of proposals: a voter is added while a partition heals, a leader fails with a change uncommitted, the
leader is removed, voters are added and removed over and over, and six seeded runs draw forty steps each from
cutting a node off, crashing and restarting one, healing, adding and removing a voter — each once with the whole log
and once with a snapshot every seven entries. After each, every fault is
healed and `RaftSafetyChecker` holds what the nodes did against Raft's guarantees: one leader per term, one log
applied by all, nothing acknowledged lost, the voters changed one at a time. These runs found that a node which had
not heard of its own addition refused its vote and left the quorum without a leader, and that a leader whose own
removal committed after its requester had given up went on leading. Not played: a process killed between a write
and its flush, and the nodes of a real cluster over their own transport.
