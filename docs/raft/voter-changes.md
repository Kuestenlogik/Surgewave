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

## What a change is

The voter set is an entry of the metadata log (`MetadataCommandType.VoterChange`) that names every voter with its
directory id and endpoints. A node goes by the newest voter set in its log from the moment it holds the entry,
committed or not, and falls back to the one before when the entry is cut off — the single-server change of the Raft
dissertation (Ongaro 2014, §4.1), which is also how KRaft does it. Until the log names voters they are those of
`ControllerQuorumVoters`; from then on the log wins, on every node and across restarts, and the setting is only how a
node finds the quorum the first time.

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
- **A leader that removes itself** commits the new voter set without counting itself and then steps down; one of the
  others takes over.
- **A node that was removed** follows the log as an observer. Until it has heard of its removal it may campaign:
  it lacks the entry that removed it, which a majority of the voters holds, so its log is behind theirs and it gets
  no vote. Whether a candidate is a voter is not asked, as in KRaft — the node asked may hold the older voter set.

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

## Where Surgewave differs from KRaft

- **Directory ids.** A Surgewave node has no directory id. The voters of the configuration have the zero id
  (`AAAAAAAAAAAAAAAAAAAAAA`), which is what `describe` reports and what `remove-controller` is given for them. A voter
  that was added with a directory id keeps it; a removal that names another one is refused. A removal with the zero
  id means the node whatever its directory.
- **Endpoints.** The listeners a change names are kept in the voter set, but the log is replicated over the
  replication endpoint the cluster knows for the node, and that is the endpoint `DescribeQuorum` names.
- **The log's format.** The voter set is Surgewave's own entry, not Kafka's `VotersRecord`, and the log is pushed to
  the nodes, not fetched by them. A Kafka controller cannot join this quorum; that is the mixed cluster of #339.
- **`kraft.version`.** There is no feature level to raise before voters can be changed.

## How it is held

`RaftVoterChangeTests` runs four nodes that reach each other in memory: an observer is added and votes on every node;
a voter is removed and the rest decide without it; a leader removes itself; a change that is not committed holds up
the next one and is cut off by a new leader on the other side of a broken link; a restarted node has the voters of
its log. `JavaClientClusterTests.KafkaMetadataQuorumRemovesAControllerAndAddsItAgain` runs Kafka's
`kafka-metadata-quorum.sh` against three brokers. Not run yet: the linearizability and chaos suites over changes of
the voters under partitions and leader failures.
