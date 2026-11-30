---
title: A cluster that starts and answers as Kafka does
version: 0.7.3
---

0.7.3 is about how a cluster starts and what it answers. A broker is ready only once the controller has registered
it, one controller with brokers that do not vote starts at all, an embedded cluster is started in one call, and a
series of answers follows what Apache Kafka's trunk changed in October and November 2026. Some of these answers are
refusals where the broker used to say yes: see the breaking changes.

## Fixes

### Following Apache Kafka: what changed there between October and November 2026 (#319)

Kafka's trunk was read from 2026-10-20 to 2026-11-30 for what a compatible broker has to follow. Taken over so far:

- **SyncGroup while the coordinator loads** is answered `REBALANCE_IN_PROGRESS`, which makes the member rejoin. It
  was answered `COORDINATOR_LOAD_IN_PROGRESS`, which the classic Java consumer does not expect there: its `poll`
  throws, and a Connect worker exits (KAFKA-21468).
- **A coordinator that takes a partition over** serves it once the in-sync replicas hold what it found at the
  partition's end. What the leader before wrote last may be above the high watermark, and a coordinator that acted on
  it had acted on what the next leader never saw (KAFKA-21349). Until then its requests are answered
  `COORDINATOR_LOAD_IN_PROGRESS`.
- **An ApiVersions request newer than the broker** is answered in version 0 with `UNSUPPORTED_VERSION` and the
  versions the broker takes, and is read no further than the four fixed fields of its header. It was answered in the
  version asked for, as if the broker knew it (KAFKA-21160).
- **ListGroups v6** (KIP-1388): `RequireCommittedOffsets` lists only groups with at least one committed offset. The
  Java admin client sends v6 when that option is set.
- **DescribeGroups** describes the members of a classic group that is rebalancing without an assignment
  (KAFKA-21648).
- **ShareFetch** with a negative `MaxRecords` is `INVALID_REQUEST`; it was taken for 100.
- **GetTelemetrySubscriptions and PushTelemetry** refuse Kafka's reserved client instance ids with `INVALID_REQUEST`.
- **AlterUserScramCredentials** takes 4096 to 16384 iterations and answers `UNACCEPTABLE_CREDENTIAL` outside, as
  Kafka's controller does. Any positive count was taken, and a credential above 16384 is one no Java client can use.
- **SASL/PLAIN** hashes and compares the password of a user that does not exist as of one that does; answering at
  once told by the time it took which user names exist.
- **CreateTopics and CreatePartitions** refuse a topic whose last partition would have a log directory name longer
  than 255 characters, with `INVALID_PARTITIONS`: no broker can create such a directory.
- **IncrementalAlterConfigs** answers an operation Kafka does not have with `INVALID_REQUEST`; it was reported as
  `INVALID_CONFIG`.
- **A negative size in a request** — a varint that overflows into the sign bit, as the size of an unknown tagged
  field — is an unreadable request like any other.


### The brokers of an embedded cluster are started together and handed back ready (#264)

`SurgewaveRuntime.StartAsync` hands back a broker caught up with its metadata log only where that broker is its
whole quorum; a broker of several gets there once a majority runs, and whoever embedded a cluster started its
brokers one after the other and found out for itself when the cluster could be used. `SurgewaveRuntime.StartClusterAsync`
takes the options of all brokers, starts them and returns once each has caught up and is registered with the
controller; if one does not start, those that did are stopped and the failure is the caller's.
`WaitForMetadataCaughtUpAsync` now reports a cluster component that failed to start instead of waiting it out.
The client listener of a broker started on its own with `StartAsync` still opens before the broker has caught up.

### One controller and brokers that do not vote: the controller elects itself (#259)

A broker that is the only voter of the declared controller quorum, and is told of other brokers through its
cluster nodes, waited for a peer before its first election. None of those brokers is a voter, so it was never told
of one and never became the controller: a cluster of one controller and several brokers did not start. A declared
quorum now says who is waited for; the cluster nodes do only where no quorum is declared.

### A broker is ready only once the controller has registered it (#271)

A broker reported ready, and answered clients, as soon as it had caught up with the metadata log; its lifecycle
loop registered it with the controller a moment later. Registration is now part of the startup handshake, as a
Kafka broker starts processing requests only once the controller has registered it: the broker accepts clients,
`/health/ready` answers 200 and the ready line is logged once its own registration is in the metadata log and applied
on the broker itself. A registration an earlier run of the broker left in the log does not count.

A broker that started before the other voters also never registered where one voter stayed down: the attempts it
had made before a controller existed were counted against the controller named afterwards, which was then never
asked. A broker now counts against a controller only what that controller failed to answer, and asks it again once
the other voters did not answer either.

### A topic is not created with fewer replicas than asked for (#315)

A topic asked for with more replicas than the cluster has brokers was created with as many replicas as there were
brokers, and the client was told nothing: three replicas asked for on two brokers were two, for good. Such a request
is now refused, as Kafka refuses it: `INVALID_REPLICATION_FACTOR` over the Kafka protocol and gRPC, also for a topic
that would be auto-created with a default replication factor the cluster cannot carry, and `InvalidRequest` over the
native protocol. A broker on its own, without a cluster, is unchanged.

### A broker that joined is unfenced by the controller (#316)

The shipped broker reported no metadata position with its heartbeats, so the controller never held a broker that
had joined to be caught up and it stayed fenced; DescribeCluster on the controller reported it so. The broker now
reports its Raft node's commit index, as the embedded runtime did.

### A stopping broker does not tell its leader that their logs differ (#266)

A broker that stops ends its Raft node before the server that takes the other brokers' requests. For that moment
the leader's requests were answered "not accepted", which is a follower's word for a log that does not match: the
leader lowered that follower's position by one with every heartbeat and counted the answers as contact. A stopped
node now leaves such a request unanswered, as a broker that is gone does. The controller's stop also waits for what
it had started beside its loop — taking office, creating the internal topics, a rebalance — which used to run on
after the stop had returned, and stopping the queue of replica transitions a second time no longer throws.

## Breaking changes

Surgewave is before 1.0 and replaces behaviour in one cut. What a client or an embedding host sees differently:

### Answers that are refusals now (#315, #319)

- CreateTopics, and Metadata for an auto-created topic, answer `INVALID_REPLICATION_FACTOR` where the replication
  factor is above the number of brokers in the cluster; the native protocol answers `InvalidRequest`. Such a topic
  used to be created with fewer replicas.
- AlterUserScramCredentials answers `UNACCEPTABLE_CREDENTIAL` for fewer than 4096 or more than 16384 iterations.
- CreateTopics and CreatePartitions answer `INVALID_PARTITIONS` for a log directory name of more than 255
  characters; IncrementalAlterConfigs answers `INVALID_REQUEST` for an operation Kafka does not have; ShareFetch
  answers `INVALID_REQUEST` for a negative `MaxRecords`; the telemetry requests answer `INVALID_REQUEST` for a
  reserved client instance id.
- An ApiVersions request above version 5 is answered in version 0 with `UNSUPPORTED_VERSION`.

### Ready later (#271)

`/health/ready`, the ready line and the client listener of the shipped broker wait for the broker's registration
with the controller as well as for the metadata log. Whatever starts brokers must still not wait for one to be ready
before it starts the next.

### For hosts that embed the broker (#264, #316, #259)

- `BrokerLifecycleLoop` takes its metadata position as a required argument.
- `TestWaitHelpers.WaitForClusterStabilizationAsync` is gone: start the brokers of a cluster with
  `SurgewaveRuntime.StartClusterAsync`, which hands them back ready.
- `IConsumerGroupCoordinator` has a new member, `HasCommittedOffsets`.
- `RaftNode.HandleAppendEntriesAsync` throws `ObjectDisposedException` on a disposed node instead of answering
  "not accepted".
