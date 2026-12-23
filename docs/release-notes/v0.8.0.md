---
title: A cluster that keeps what it was given, and asks who wants it
version: 0.8.0
---

0.8.0 is about a cluster that can be relied on. Replicas agree on their records after a failure, consumers read what is
replicated, and transactions, producers, users and access rights outlive a restart. With SASL or ACLs on, every request
of every protocol asks who sends it and what they may do. The voters of the metadata log change while the cluster runs,
partitions move between brokers, Streams applications share their work over several instances, and an embedded broker is
the broker.

**Before you upgrade**, read the breaking changes. Three of them can stop a client or delete data that used to stay:

- A broker with SASL answers nobody who has not signed in, on the native protocol neither. Native clients and Connect need
  a user, or `AllowAnonymous` for the time of the move.
- `retention.ms` of a topic counts now. A topic with a shorter one than the broker's deletes what is older.
- Plugins are rebuilt against this version.

## Highlights

### The voters of the metadata log are changed in the running cluster (#341)

A voter of the metadata log is added or removed without a restart, with Kafka's `AddRaftVoter` and `RemoveRaftVoter`
(KIP-853) — `kafka-metadata-quorum.sh add-controller` and `remove-controller` work against a Surgewave cluster. The
requests were answered `UNSUPPORTED_VERSION`; the voters were those of `ControllerQuorumVoters`, read at startup.

The voter set is now an entry of the metadata log. One voter changes at a time; a node goes by the newest voter set
in its log, and once the log names the voters it wins over the configured list on every node and across restarts.
Any broker takes the request and hands it to the leader. A node is added once it has caught up as an observer; a
leader that removes itself steps down when the others have committed the change. The answers are Kafka's: `DUPLICATE_VOTER`, `VOTER_NOT_FOUND`, `REQUEST_TIMED_OUT` while
the leader has not committed in its term or another change is open, `NOT_LEADER_OR_FOLLOWER` where no leader took
the request. `AddRaftVoter` is advertised in versions 0 to 1, `RemoveRaftVoter` in version 0. `DescribeQuorum` names
a voter with the directory id it was added with.

It is Surgewave's own Raft that makes the change, not KRaft: a node has no directory id of its own (the configured
voters have the zero id), the voter set is not Kafka's `VotersRecord`, and a Kafka controller cannot join the
quorum. New setting `RaftVoterChangeTimeoutMs` (30000) for the requests that carry no timeout. See
`docs/raft/voter-changes.md`.

### The quorum of the metadata log over gRPC, REST and the CLI (#343)

`ClusterService` has `DescribeQuorum`, `AddRaftVoter` and `RemoveRaftVoter`, with their REST forms `GET /v3/quorum`,
`POST /v3/quorum/voters` and `DELETE /v3/quorum/voters/{node_id}`; every broker takes them and hands them to the
leader of the metadata log. On top of them `surgewave cluster raft add-voter <node-id>` and
`surgewave cluster raft remove-voter <node-id>` change the voters, and `surgewave cluster raft` and
`surgewave cluster status` name the voters and the observers from the leader's view. The gRPC API's `ErrorCode` has
`DUPLICATE_VOTER` (40), `VOTER_NOT_FOUND` (41) and `INVALID_REQUEST` (42). See `docs/raft/voter-changes.md` and
`docs/tools/cli-reference.md`.

### A broker that was never a voter joins the quorum (#347)

A broker with the controller role whose `ControllerQuorumVoters` names the voters there are, and not itself, starts
and waits to be added: it follows the metadata log as an observer until `surgewave cluster raft add-voter`,
`POST /v3/quorum/voters` or Kafka's `add-controller` gives it a vote, and goes by the voters of its log from then
on, across restarts and with its settings unchanged. The configuration used to be refused at startup, so a broker
that was to be added had to start with `ProcessRoles: broker`. See `docs/raft/voter-changes.md`.

### A node of the quorum has a directory id of its own (#347)

A broker registers with the id of its log directory (`directory.id` in `meta.properties`), and that is the node's
directory id as a voter of the metadata log, as in KRaft. `DescribeQuorum` — Kafka's, the gRPC call, `GET /v3/quorum`
and `surgewave cluster raft` — names every voter and observer with it; the voters of the configuration and the
observers had the zero id. A node that is added with no directory named gets its own, so
`surgewave cluster raft add-voter <node-id>` needs none. A removal that names a directory is refused with
`VOTER_NOT_FOUND` where the voter's is another, for the voters of the configuration as well; it used to be held
against voters that had been added with a directory only. The inter-broker registration carries the id as a last
field; a registration without it is read as one that names none.

All of a description is the leader's: its answer to the broker that was asked carries the voter set of its log,
with the directory and the endpoints each voter was added with. The asked broker read them from its own log, which
may hold the entry of a change a moment after the leader has committed it, and a description right after an
addition could name the new voter without its endpoints. The inter-broker answer carries the voter set as a last
field; an answer without it is read as one whose log names none.

### A voter keeps its entry of the voter set true, and is reached by it (#347, #356)

No broker sent `UpdateRaftVoter`, so an entry of the voter set stayed as the change that wrote it had named it: the
voters of the configuration, which the first change writes into the log, without directory and endpoint, and a
voter that moved with the endpoint it had. A broker now tells the leader its directory and its replication endpoint
after a start, as soon as it knows a leader, and the leader updates the entry where it says something else.
`DescribeQuorum` names the voter with both.

An update is held against the voter's directory, as a removal is: one that names another is refused with
`VOTER_NOT_FOUND`. It replaced the voter's directory, so a node that started under the id of a voter could have
taken its vote.

The metadata log is replicated to a voter at the endpoint its entry names, and at the one its broker registered with
where the entry names none or is not answered at. A Raft request names the node it is for, as a last field that
brokers of earlier versions leave unread; a node that gets one for another node does not answer it. See
`docs/raft/voter-changes.md`.

### The quorum's calls ask for rights and are in the audit log (#347)

Neither Kafka's raft requests nor the quorum calls of the gRPC API asked who was calling. On a broker with ACLs,
describing the quorum of the metadata log takes `DESCRIBE` on the cluster (the resource `kafka-cluster`) and changing
its voters `ALTER`, as in Kafka — for Kafka's `DescribeQuorum`, `AddRaftVoter`, `RemoveRaftVoter` and
`UpdateRaftVoter`, refused with `CLUSTER_AUTHORIZATION_FAILED`, and for the gRPC calls with their REST form and
`surgewave cluster raft`, refused with `ACL_DENIED`. One place asks for both ways in (`QuorumAccess`). A broker
without ACLs allows both as before.

Every addition and removal that is asked for is an event of the audit log, made, refused or failed: `VoterAdded`
and `VoterRemoved`, with the principal, the address, the node and how it ended. `IAuditLogger` has
`LogClusterEvent` for it.

**Upgrading:** on a broker with `Surgewave:Security:AclEnabled`, a principal that describes or changes the quorum
needs an ACL for it — `kafka-metadata-quorum.sh` and `surgewave cluster raft` are refused without one. A super user
needs none.

### Every call of the gRPC API has its REST form (#347)

23 calls had none. They have their `google.api.http` rule now and are served through JSON transcoding like the
rest:

| Service | REST |
|---|---|
| Admin | `POST /v3/elections`, `GET /v3/broker`, `GET /v3/topics/{topic}/partitions/{partition}` |
| Quota | `GET` and `PUT /v3/quotas/config`, `GET /v3/quotas/clients`, `GET /v3/quotas/clients/{client_id}` |
| Security | `GET` and `POST /v3/acls`, `POST /v3/acls/delete` (the filters are a list, which a `DELETE` cannot carry) |
| Schema registry | under `/v3/schema-registry`: `GET /subjects`, `GET` and `POST /subjects/{subject}/versions`, `GET` and `DELETE /subjects/{subject}/versions/{version}`, `DELETE /subjects/{subject}`, `GET /schemas/ids/{id}`, `GET /schemas/types`, `POST /compatibility/subjects/{subject}/versions/{version}`, `GET` and `PUT /config` and `/config/{subject}` |
| Cluster | `GET /v3/health/watch` — a server stream, one JSON message a line |
| Consumer | `GET /v3/topics/{topic}/partitions/{partition}/records` — a server stream, one JSON message a line |

The schema registry's own REST API (`/subjects`, `/schemas`, `/config`) is untouched; the routes above are the gRPC
calls.

`EveryRpcHasItsHttpFormTests` reads every call from the descriptors and fails for one that has no rule, for a rule
that names a field the request does not have or sends a body with `GET` or `DELETE`, and for two calls on one route.
The three calls that take a stream from the client — `ProduceBatch`, `ProduceStream`, `ConsumeStream` — are its
stated exceptions: transcoding does not carry them, and their WebSocket form is #352.
`EveryServiceAnswersOverRestTests` calls the new routes on the shipped broker.

### A Raft quorum under faults, held against Raft's guarantees (#343)

`Kuestenlogik.Surgewave.Testing.Chaos` has a `RaftChaosQuorum`: Raft nodes that reach each other in memory, whose
links are cut and mended, that crash and start again on what they wrote, and whose voters are changed under a load
of proposals. `RaftSafetyChecker` holds what the nodes were seen to do against what Raft guarantees whatever fails —
one leader per term, one log applied by all, nothing acknowledged lost, the voters changed one at a time. The runs
over voter changes found #344 and #345. See `docs/testing/chaos-testing.md`.

### Several instances of a Streams application share its partitions (#42)

A Streams application read every partition of its topics in every instance, so a second instance processed everything a
second time. Instances with the same `ApplicationId` now form a consumer group: the broker shares the partitions out,
moves them when an instance comes, closes or goes silent, and partitions of the same number stay together over the
topics, so that joins find both of their sides. Only partitions that change hands are taken away, after the records in
hand are finished and committed. `SessionTimeoutMs` and `HeartbeatIntervalMs` of `StreamsConfig` say when a silent
instance is given up.

An application now also commits its offsets every `CommitIntervalMs` and when it closes. Until now it did only when
`Commit()` was called, and started from the beginning otherwise.

Close every instance of an earlier version before starting one of this version: the earlier ones know nothing of the
group and read every partition.

### Transactions over the native protocol (#44)

`client.Transactions.BeginTransaction(id)` could begin and end a transaction, but no message could be written in it: the
native protocol had no way to say that a message belongs to one. `SendAsync` and `SendBatchAsync` of the transaction now
do. They use a new opcode, `ProduceTransactional`, which an older broker refuses instead of taking the message outside
the transaction.

`IsolationLevel.ReadCommitted` of the native consumer had no effect. It now leaves out the messages of aborted
transactions, and waits for the outcome of running ones. `ReceiveResult.NextOffset` says where to go on.

### Streams applications write to the broker, exactly once if asked to (#44)

A `StreamsApplication` did not write anything: `To(topic)` reached the test driver only, changelogs and dead letters
were dropped, and the transactions of `ProcessingGuarantee.ExactlyOnce` were counters in memory. Now sinks, changelogs
and dead letters go to the broker. By default the offsets of the input are committed after its output has been
written; with `ExactlyOnce` they are committed in one transaction with it, and only committed input is read. When a
record or a transaction fails, nothing of it is visible, and the application goes on from the last commit.

A key-value store whose supplier has a `ChangelogConfig` writes its changes to a compacted topic, which the application
creates, and an instance that takes a partition over restores the store from there. `ApplicationId` is no longer needed
on the supplier. **Check before upgrading**: a topology with a `To` that ran without effect now writes to that topic,
and stops when the broker refuses, unless `ProductionExceptionHandler` says otherwise. Readers of committed records see
exactly-once output with each commit, so `CommitIntervalMs` (30 seconds by default) is the delay. See
`docs/features/streams.md`.

### Consumers read from the leader in their own availability zone (#132)

The new server-side assignor `rack-aware` gives a partition to a member of the group in the rack of its leader, as
far as the partitions stay balanced. It takes `group.protocol=consumer`, `group.remote.assignor=rack-aware` and
`client.rack` at the consumer, and `Rack` at the brokers. In a cluster of three zones with a consumer in each, twelve
partitions are read without crossing a zone. It is not the default; see `docs/clustering/replication.md`.

An embedded broker takes its rack from `SurgewaveRuntimeBuilder.WithRack`; `Rack` in a configuration given to
`ConfigureFrom` was dropped.

### Whose clock stamps a record, and how far off it may be (#328)

`message.timestamp.type=LogAppendTime` has the broker stamp a topic's batches with the time it appends them. The
config was accepted and had no effect. Every way in is stamped, the native protocol and gRPC as well as Kafka's, and
every reader reports the stamped time.

`message.timestamp.before.max.ms` and `message.timestamp.after.max.ms` bound the timestamps a Kafka client may
produce; a record outside is refused with `INVALID_TIMESTAMP`, by its index. The broker defaults are
`LogMessageTimestampBeforeMaxMs` and `LogMessageTimestampAfterMaxMs`, also as
`log.message.timestamp.before.max.ms` and `log.message.timestamp.after.max.ms` at runtime. Neither bounds anything
by default; Kafka's default for the future is one hour since 4.0.

### Partitions really move between brokers (#249)

`AlterPartitionReassignments`, `surgewave partitions reassign` and the REST and gRPC calls behind them answered with
success and moved nothing: the manager that was to carry the plan out was never started, and nothing told the other
brokers. A move is now a change of the partition's replicas in the metadata log. The new replicas join and catch up,
the old ones leave once all new ones are in sync, the leadership is handed over where the leader goes, and the logs left
behind are deleted. A move survives a restart and a change of the controller, can be cancelled or replaced, and
Kafka's own `kafka-reassign-partitions.sh` executes, verifies and cancels against a Surgewave cluster.

Replication is not throttled: `ReassignmentThrottleBytesPerSec` was documented as if it were, and the documentation now
says that it has no effect. See `docs/clustering/replication.md`.

A topic's deletion in the metadata log is final for its partitions: a leadership change of the topic that was still
being carried out when the deletion was applied could bring a partition of it back.

A broker that has missed many changes catches up with a new controller at once. The controller used to look for the
point where their metadata logs part by one entry with each heartbeat, so a broker behind by a thousand entries got none
for a thousand heartbeats.

### A new consumer group waits for its members before the first assignment

The first consumer of an empty group got every partition, and gave most of them back seconds later when the second one
arrived. The broker now holds the first assignment for 3 seconds, as Kafka does (`group.initial.rebalance.delay.ms`), so
consumers started together share it. Each further consumer extends the wait by as much, up to the group's rebalance
timeout. A consumer that starts alone therefore gets its first records up to 3 seconds later than before.

`GroupInitialRebalanceDelayMs` sets the delay, 0 turns it off. The embedded runtime keeps none unless
`WithInitialRebalanceDelay` sets one. The classic protocol only; groups of the new protocol (KIP-848) are not affected.
(#286)

### A client is told where a partition's leader is

A produce or fetch that reaches a broker that does not lead the partition was refused without a hint, and the client had
to ask for the cluster's metadata before it could go on. The answer now names the leader, its epoch and its address
(KIP-951), in Produce from v10, Fetch from v16 and the share-group requests. (#247)

### Kafka Streams applications run with `group.protocol=streams` (#192, #239)

The streams group protocol (KIP-1071) was a sketch: it gave every member its tasks at once, whether their owner had
let go of them or not, created none of the topics an application needs, and lost its groups with the broker. An Apache
Kafka Streams application did not start on it, because the broker did not announce `streams.version`.

It is now Kafka's protocol:

- The coordinator creates the repartition and changelog topics, and says so when a source topic is missing or partition counts do not fit.
- A task goes to another member only once its owner gave it up. Tasks stay where they are when members come and go.
- Static members, epochs that fence, standby tasks, spreading them over racks by client tags, endpoints for interactive queries and the shutdown of a whole application.
- A group's state is in `__consumer_offsets`, so it outlives its coordinator.
- `StreamsGroupHeartbeat` and `StreamsGroupDescribe` v1, and `StreamsGroupTopologyDescriptionUpdate` (KIP-1331, KIP-1357).
- `streams.version` 1 is announced.

Two instances of Kafka's own word count, with exactly-once processing, share the work in the test suite and count every
word once while the coordinator is stopped. Not there: warm-up tasks and settings per group. See
[Streams Groups](../conformance/kafka-rpcs.md#streams-groups-kip-1071) and the
[settings](../setup/configuration.md#streams-group-settings).

### Share groups have a dead letter topic (#193)

A record a share group gives up — a member rejected it, or it was delivered as often as the group allows — is written
to the group's dead letter topic (KIP-1191). Until now it was archived, and nobody heard of it. The group names the
topic with `errors.deadletterqueue.topic.name`, and with `errors.deadletterqueue.copy.record.enable` the letter has the
record's key and value; the topic takes letters with `errors.deadletterqueue.group.enable=true`. Where the record came
from and why it was given up is in the letter's headers, named as Kafka names them. New settings:
`ShareDeadLetterAutoCreateTopics` (false) and `ShareDeadLetterTopicPrefix` (`dlq.`). `share.version` is offered and
finalized at 2. See `docs/transport/kafka-protocol.md`.

In a cluster, letters for a partition another broker leads go there over a new inter-broker request. A broker of an
earlier version does not know it: while such a broker leads a partition of the dead letter topic, its letters are
tried five times and then lost, with an error in the log. Set the group's topic once every broker is upgraded.

### More settings for the controller quorum

`RaftConnectTimeoutMs` (3000) and `RaftRequestTimeoutMs` (5000) bound a connection attempt and a request between two
nodes of the quorum; both were fixed in code. `RaftIsolationTimeoutMs` (10000) and `RaftVoterChangeTimeoutMs` (30000)
existed but could not be set in the broker's configuration. (#278)

### An embedded broker lets clients in once it has caught up (#318, #296)

An embedded broker of a controller quorum accepted clients before its cluster components existed, and answered them from
metadata it had not applied, without knowing its controller. `SurgewaveRuntime` now does as the shipped host does: the
client port is bound when `StartAsync` returns, a client that connects waits in the listen backlog, and it is let in once
the broker has caught up with the metadata log, which includes knowing the controller. `StartAsync` of one broker of
several still returns before that, since the quorum may not run yet; `WaitForMetadataCaughtUpAsync` completes when
clients are let in, and `StartClusterAsync` waits for it on every broker. A broker without a cluster, and one that is its
whole quorum, are ready when `StartAsync` returns, as before. `SurgewaveBroker.WaitUntilListeningAsync` is new: it
completes when the port is bound.

### A broker tells clients the address of the network they come from (#273)

A broker advertised one name. A client on the Docker host, or outside a Kubernetes cluster, reached a published port
and was then sent to container or pod names it cannot resolve, so the chart's external LoadBalancer could not work for
it.

`Surgewave:Listeners` gives a broker further client listeners, each with a name, a port and the address its clients
are told: Kafka's `listeners` and `advertised.listeners` with a listener per name. A client is told every broker at the
address of the listener it came in on, over the Kafka wire protocol and the native protocol: in the metadata, the
cluster description, the coordinator lookup and the leader hints of produce and fetch. `{id}` in the advertised host,
an address per broker id and an advertised port plus the broker id let brokers share one configuration. The listeners
of a broker are part of its registration in the metadata log. See
`docs/setup/configuration.md`.

- **Helm chart:** `service.external.enabled` gives each broker a listener for clients outside the cluster and a service
  of its own, `<release>-external-<id>`, as a load balancer or a node port, next to `<release>-external` to bootstrap
  from. Without `service.external.advertisedHost` or `advertisedHosts` the load balancers are created and the brokers
  tell the pod names as before.
- **Manifests:** the `surgewave-external` LoadBalancer has left `surgewave-service.yaml`. `surgewave-external.yaml` has
  a NodePort service per broker, whose addresses the brokers tell. `kubectl apply` does not delete the old service:
  `kubectl delete service surgewave-external`.
- **Compose:** clients on the Docker host use `localhost:19092`, in the cluster file also 19093 and 19094.
- `DescribeConfigs` answers `listeners` with the addresses the listeners bind and `advertised.listeners` with those
  clients are told; both used to be the advertised one.
- The native protocol's coordinator lookup named the coordinator's id with the address of the broker asked. It names
  the coordinator's own.

### A native client reaches the whole cluster through one broker (#282)

A native client sent everything to the broker it was connected to. For a partition that another
broker led, a produce failed with `NotLeader`. A fetch was worse off: a broker that hosted another
partition of the topic opened an empty log for the one it had no replica of, and answered from it,
with no records and end offset 0. The operations of a consumer group failed on every broker but
the group's coordinator.

The client now asks who leads the partition or coordinates the group, connects there and sends the
request again; later requests go there at once. A broker answers `NotLeader` to a fetch of a
partition it has no replica of, and to a question for the offsets of any partition it does not
lead. Transactions and streaming subscriptions are not sent on. See
[the .NET client](../clients/dotnet.md#clients-of-a-cluster).

### Connect runs on one broker of a cluster and moves when that broker goes (#282)

With the embedded Connect worker on, every broker of a cluster ran a worker of its own, and only the
one that led the partitions of the stores had the stored connectors and pipelines. The others listed
none and refused changes.

One broker runs them now, the leader of the config topic's partition. The other brokers pass the
requests of the Connect and the pipeline API on to it, REST and gRPC alike, so any broker can be
asked. When that broker stops or fails, another one starts what is stored.

The worker's topics get `DefaultReplicationFactor` replicas in a cluster, or
`Surgewave:Connect:InternalTopicReplicationFactor`. Topics an earlier version created keep their one
replica until they are reassigned. Switch Connect on for every broker or for none. See
[Embedded Connect](../deployment/docker.md#embedded-connect).

### The native protocol confirms a record once the replicas have it (#282)

A native producer's `RequiredAcks = -1` was taken and never sent: each send was confirmed once the
leader had the record, and the record was gone when that broker failed before a replica had fetched
it. The broker waits for the in-sync replicas now, and refuses the send with `NotEnoughReplicas`
where there are fewer than `min.insync.replicas`. The default stays at the leader. `RequiredAcks` is
on `SurgewaveNativeClient` and on the producers' options; see
[Acknowledgements](../clients/dotnet.md#acknowledgements).

Connect asks for it for everything it writes: the records of source connectors, their offsets, and
the stored connectors and pipelines.

### The broker is an MCP server for AI agents (#355)

With `Surgewave:Mcp:Enabled` an AI agent uses the broker over the Model Context Protocol, at `/mcp`. Every call of the
gRPC API is a tool: topics, records, consumer groups, transactions, the schema registry, Connect, quotas, ACLs and the
quorum. The tools are read from the definitions of the API, so a new call is one as well; only the two calls that are
a conversation in both directions have none. A tool sends its gRPC call through the broker with the token and the
address of the caller, so rights, audit log and errors are those of the call; where the REST API asks for a role, the
tool does. Long lists come in pages (`pageSize`, `pageToken`), and the calls that stream listen for a number of
messages or a time. See `docs/ai/mcp-server.md`.

The calls of the gRPC API now say in their `.proto` files what they do.

### The streaming calls of the gRPC API over a WebSocket (#352)

`ProduceBatch`, `ProduceStream` and `ConsumeStream` take a stream of messages from the client, and were the only calls
of the gRPC API without an HTTP form. They have one now: a WebSocket at `/v3/streams/producer/produce-batch`,
`/v3/streams/producer/produce-stream` and `/v3/streams/consumer/consume-stream`, with one JSON message of the call in
each text message. It is the same call, with its rights and its errors, and needs no plugin. A web page of another
origin is refused unless `Surgewave:Security:WebSocketOrigins` names it. See `docs/transport/websocket.md`.

### The metadata log is cut behind snapshots (#354)

The metadata log grew for as long as a cluster lived, on disk and in memory, and a node that started read all of it.
Every node now writes a snapshot of the metadata once it has applied 10,000 entries since the last one
(`RaftSnapshotEntries`, `WithRaftSnapshots` for an embedded broker) and drops the entries the snapshot covers, all but the last 1,000
(`RaftSnapshotRetainedEntries`). A node that needs entries the leader has dropped is sent the leader's snapshot and
then the entries behind it, and ends up as if it had applied them all: it takes over and follows its partitions,
deletes what it holds of deleted topics, and lets go of partitions it was taken out of. A snapshot names the voters of
the log too, those added in the running cluster among them.

Upgrade every node before the log is cut: an older version cannot read a log that was, and cannot be sent a snapshot.
`RaftSnapshotEntries` set to 0 keeps the log whole for that time. See
[Raft log](../clustering/raft.md#raft-log).

### A client of the schema registry in the SDK, and records as JSON (#62)

`SchemaRegistryClient` in `Kuestenlogik.Surgewave.Schema.Registry.Client` talks to the registry over its REST API,
Surgewave's own or any that speaks Confluent's. Serializers take it, and it lists the subjects and finds the schema of a
topic. `PayloadReader` reads keys and values as JSON by the schemas they name, for tools that have no types for them:
JSON by itself, Avro and MessagePack with the decoders in the packages of their formats. See
[Looking into a topic without its types](../features/schema-registry.md#looking-into-a-topic-without-its-types).

### The public API plugins build against is declared and checked

The nine contract assemblies (`Core`, `Plugins`, `Broker.Abstractions`, `Coordination`, `Protocol`, `Transport`, `Storage`,
`Storage.Engine` and `Connect.Abstractions`) list their public surface in `PublicAPI.Shipped.txt` and
`PublicAPI.Unshipped.txt`. A member that becomes public by accident fails the build, and so does one that goes away
unannounced. The shipped files hold the surface of 0.7.3, so the unshipped ones show what this version changes for plugin
authors. A project that takes in the Kafka protocol without declaring it no longer builds, and CI proves that a trimmed
application still finds the Kafka client (#130).

### A Kafka broker's configuration is taken over, and the settings go by their own names

Surgewave's settings are the `Surgewave` section of the .NET configuration, and Kafka's names are a translation on top.
`surgewave config from-kafka server.properties` turns a Kafka broker's file into JSON, or the broker reads the file itself
with `Surgewave:Kafka:PropertiesFile`. Without that setting nothing is translated. A property Surgewave cannot express stops the start,
and the message says what it needs instead.

At runtime a setting is changed by its own name (`DefaultNumPartitions`) or by Kafka's (`num.partitions`). A broker
without the Kafka protocol lists the settings by their own names. `surgewave broker config alter` works now; the native
protocol refused every change (#70).

### A small package for libraries that use a client

`Kuestenlogik.Surgewave.Client.Abstractions` has the contracts of the .NET client: `ISurgewaveClient`, producer and consumer, options, results,
serializers, exceptions and `SurgewaveClientBuilder`. A library references it, the application that uses the library references
`Kuestenlogik.Surgewave.Client` in whatever version it wants, and the builder finds the client at run time. So a library no longer has to
be rebuilt for each release of the client. `Kuestenlogik.Surgewave.Schema.Registry.Client` needs no more than the contracts either. The types
keep their namespaces, and the client forwards them: an application that was compiled before keeps running, and it needs no new
reference. See [.NET client](../clients/dotnet.md#using-a-client-in-a-library). (#115)

### Several instances of Control share roles and alert rules

With `Surgewave:SharedState` set, Control keeps its roles, assignments, alert rules, notification channels and alert history in a
compacted topic of the brokers instead of two files on its host. All instances see a change at once, changes at the same time
are both kept, and one instance evaluates the alert rules, so that nobody is notified twice. The topic is encrypted with a key
you choose. The Helm chart has `control.sharedState` for it. Nothing changes for a single instance without the setting. See
[Several instances of Control](../operations/control.md). (#67)

### The embedded broker is the broker (#206)

The broker application and `SurgewaveRuntime` each put the broker together themselves, some hundred lines apiece, and
every fix had to land in both. There is one composition root now, `AddSurgewaveBroker` in `Kuestenlogik.Surgewave.Broker`,
and both start and stop the same engine from it. A test refuses a host that makes a part of the broker itself.

What only the broker application had is in the embedded broker with that: SASL with PLAIN, SCRAM and OAUTHBEARER, access
rules, the audit log, persisted quotas, producer deduplication, delayed messages, the dead letter queue, key-value
buckets, consumer lag, the sweep of expired groups and partition reassignment.

- `SurgewaveRuntimeBuilder.WithConfiguration(section)` takes the broker's settings from a section of the host's
  configuration, by the names the broker application uses. A setting the section does not name keeps the embedded default.
- `builder.AddSurgewaveBroker("Messaging")` in `Kuestenlogik.Surgewave.Hosting` does so for a generic host, and
  `AddHealthChecks().AddSurgewaveBroker()` adds the broker's readiness to the host's health checks.
- `SurgewaveRuntime.MetadataStanding` says how a broker of a cluster stands to its metadata log.

**Check before you upgrade:** `WithSasl()` and `WithAcl()` on an embedded broker had no effect, clients got in without a
password. They have one now, so the users and rules have to be configured. See
[Embedded Broker](../setup/embedded.md#configuration-section).

### The gRPC and REST API and plugins in an embedded broker (#206)

`WithHttpApi()`, from `Kuestenlogik.Surgewave.Hosting`, has a `SurgewaveRuntime` serve the gRPC and REST API of the broker
application: topics, groups, quotas, ACLs, messages, SQL, reassignment, health probes and the rest, with the same rules for
tokens. `RestAddress` and `GrpcAddress` say where; ports and certificate come from the call or from the broker's
configuration section. `PluginsDirectory` activates installed protocols, storage engines and broker plugins, and only
those of that directory. Several brokers in one process have an API and plugins each.

The API was code of the `surgewave-broker` executable. It is now the package `Kuestenlogik.Surgewave.Broker.Api`, which
both hosts use. Without `WithHttpApi` an embedded broker opens no HTTP port, as before. The Schema Registry, GraphQL and
Connect stay with the broker application. See `docs/setup/embedded.md`.

### Cluster links that mirror another cluster (#7)

A cluster link mirrors topics of another Surgewave or Kafka cluster at the same offsets, with their configuration, the
offsets of the consumer groups and, where asked, the ACLs. [Cluster Linking](../features/cluster-linking.md) describes
it, and compares it with Confluent's.

The links there were did not carry a cluster: they asked one broker of the remote cluster for everything, wrote on
every broker to partitions it did not lead, and forgot after a restart that a mirror is one, so that clients could write
to it. Now:

- A mirror refuses records of clients over every protocol, before and after a restart and on every broker.
- Each broker fetches the partitions it leads from their leaders in the remote cluster, over one connection for many
  partitions, and follows when a leader moves. A remote cluster that is away is tried until it is back.
- A link signs in with SASL/PLAIN or SCRAM and speaks TLS (`SecurityProtocol`, `SaslMechanism`, `Ssl…`).
- A link made over REST or with `surgewave link create` runs on every broker and outlasts a restart.
- `TopicPrefix` lets two clusters mirror each other. `ConsumerGroupFilter` and `SyncAcls` say what else comes along.
- `GET /api/cluster-links/{linkId}/mirror-topics` and `surgewave link describe` show the lag of each partition and what
  holds it up. The meter `Kuestenlogik.Surgewave.GeoReplication` is exported.
- The `surgewave link` commands and `mirror promote` / `failover` take `--broker-url`, and show the lag, which was 0
  whatever it was.

### A waiting Kafka consumer waits

- A fetch waits for `fetch.max.wait.ms` until there are `fetch.min.bytes`, and is answered when they arrive. It was
  answered at once with nothing, and a consumer at the end of its partitions asked again without a pause, which kept the
  consumer and the broker busy while nothing happened.
- A fetch from an offset whose records retention or `DeleteRecords` has removed, or from one past the end, is answered
  with `OFFSET_OUT_OF_RANGE`, and the client goes where its `auto.offset.reset` says. It was answered with nothing, and
  such a consumer never got a record again. Over the native protocol the consumer goes on with the oldest record there is.

### Clients for Python, Go and Rust (#4)

There are clients for three more languages that speak the native protocol, under `clients/`: for Python on asyncio, for
Go with contexts and nothing but the standard library, and for Rust on tokio, which hands out what it reads without
copying it. Each has a producer that batches per partition, a consumer for single partitions, topics and consumer
groups, topic administration, and TLS. They choose the partition of a key as Kafka's Java client does, follow a
partition or a group to another broker, and do not send a record again that a broker may already have. Members in
different languages, .NET included, can share one consumer group.

They are at version 0.1 and are installed from the repository; they are not on PyPI or crates.io yet. Transactions, SASL
and share groups are not in them. See `docs/clients/native-clients.md`.

The specification of the native protocol names the payloads of the operations they use, and says which arrays are
counted with 16 bits; it said 32 for all of them.

### Retention: a topic's own setting counts, and a compacted topic keeps its records

The broker applied `LogRetentionHours` and `LogRetentionBytes` to every log. That had three consequences, all gone now:

- **A topic with `cleanup.policy=compact` lost its records after seven days**, once their segment was full. This included
  the internal topics and those that Schema Registry, Connect and Streams keep their state in. Such a topic now keeps its
  latest record per key whatever its age.
- **`retention.ms` and `retention.bytes` of a topic had no effect**, `-1` for "keep for good" included. They now win over the
  broker's settings.
- A segment was as old as its first record, so one that filled slowly took recent records with it. It is now as old as its
  newest record.

**Before you upgrade**, check the topics with a `retention.ms` or `retention.bytes` of their own: records beyond it were kept
until now and are deleted at the first run, five minutes after the start. In a topic with its own `retention.ms` this includes
the segment that is written to. `surgewave topics alter-config my-topic --set retention.ms=-1` keeps the records of a topic for
good.

The configuration of a topic now shows the retention and the segment size of the broker where the topic has none, instead of
`-1` and 1 GB. A change of the broker's retention takes effect without a restart.

### Replicas agree on their records, and consumers read what is replicated

After a leader failed, the replicas of a partition could differ, and consumers could read records that were lost
afterwards. All of these are fixed:

- A leader that came back kept the records nobody else had fetched, and went on behind them. Its log then held other
  records at the same offsets than the new leader's. It now drops what the new leader does not have (KIP-101) and
  fetches the rest. The same goes for the replicas after an unclean election.
- A follower whose missing records the leader had deleted already never caught up. It goes on at the leader's first
  offset now, and records deleted at the leader are deleted at the followers.
- Consumers were served records that no other replica had. When the leader failed then, those records were gone, or
  others stood at their offsets. Fetches, `ListOffsets`, the search for a timestamp and the lag of groups end at the
  high watermark now, on every protocol, and so do retention, compaction and `DeleteRecords`.
- A follower counted as in sync before it had everything that was acknowledged, and could be elected. It is let in
  once it has reached the high watermark.
- What was known of transactions and idempotent producers was in the leader's memory alone. After a restart or a change
  of the leader, `read_committed` consumers got the records of aborted transactions, and a producer that repeated a
  batch wrote it twice. Each partition keeps it with its log now, and every replica has it.
- Of a producer's batches only the last was recognized when it was sent again. A producer has up to five on their way,
  and the last five are recognized now. With `acks=all` a repeated batch was acknowledged at once, although the replicas
  might not have it; it waits for them like the first.
- A `read_committed` consumer hung for good at an aborted transaction larger than its fetch.

A cluster can be upgraded broker by broker. A partition's directory has three new files, `leader-epochs`,
`high-watermark` and `producers`; an earlier version ignores them. For the records written before the upgrade the
broker reads the last two segments of each partition at its first start, so aborted transactions in older segments are
not known. A new leader answers `ListOffsets` for the latest offset with `OFFSET_NOT_AVAILABLE` until its followers have
fetched once, which clients repeat. See `docs/clustering/replication.md` and `docs/clustering/failover.md`.

## Fixes

### A follower at work on its leader's request does not campaign against it (#350)

A follower restarted its election timer when a request of the leader arrived, and the timer ran while the node
applied the entries and wrote them to its disk. The leader sends a peer one request at a time, so for as long as
that took it sent the node nothing new. On a loaded machine — three brokers that had just started and were creating
their internal topics — a request took 600 ms against an election timeout of 150 to 300 ms: the followers campaigned
against a leader that was up and sending on time, and since both were at work on the same entries, neither had heard
from the leader "recently" and each gave the other its pre-vote. The cluster went through a dozen terms and for a
moment had no leader to answer.

The timer runs from the node's answer now, and a node that is at work on a request of its leader gives no pre-vote.
A follower whose leader has gone campaigns as before. A node says what it campaigns for — how long ago the leader's
last request arrived, how long the last answer took, how many requests are under way — and both sides warn where an
answer took longer than the shortest election timeout. The follower's warning says where the time went (#357):
waiting for the node's lock, under it and applying, saving the term, or waiting for the log to be on disk — which,
measured on a loaded machine, was the flush to disk and nothing else.

### A broker without ACLs answered the gRPC ACL calls `UNKNOWN` (#347)

`CreateAcls` and `DeleteAcls` of the gRPC API answered `UNKNOWN` with no message on a broker that has no ACL
authorizer, where Kafka's requests answer `SECURITY_DISABLED`: the service knew no code but "none" and "unknown".
It answers `SECURITY_DISABLED` with the reason. Found by calling the calls over REST.

### A broker the cluster does not know joined only where the first voter of its list led (#349)

A broker that starts against a running cluster whose brokers do not name it in `ClusterNodes` finds the controller
by asking the voters of `ControllerQuorumVoters`. A voter that answered that it is not the controller was asked
again, for good; the broker registered only where the first voter of its list happened to lead, and otherwise never
became ready. While the metadata log has not named a controller for the broker, an answer `NotController` now
moves it on to the next voter.

### The last waits of the metadata log that looked instead of being told (#267, #243)

A leader that hands its partitions over before it leaves waits until its successors hold the entry. It looked at
their progress every 10 ms; it is now told by the answer that says a node holds it. A node's election loop woke
every 50 ms to see whether its election timeout had run out; it now sleeps until the timeout does, and is woken
where a restart of the timer makes it run out earlier or the node stops leading. Nothing changes in when an
election starts. `ClusterController.OfficeChanged` and `SurgewaveRuntime.ControllerChanged` complete the next time
a broker may have gained or lost the controller role.

### Tests wait on the broker's word, and run next to each other (#243, #259, #277)

**Breaking for users of `Kuestenlogik.Surgewave.Testing`:** `TestWaitHelpers.WaitForConditionAsync`,
`TestWaitHelpers.WaitForAsync<T>`, `TestUtilities.WaitForCondition` and `TestUtilities.WaitForConditionAsync` are
gone. They looked at a condition every 100 ms. `TestSignals.WaitForAsync` waits for a state of a broker, a cluster
state, a controller or a Raft node on that object's own signal of a change; `ClientDrive.Until` drives a Kafka
client, whose `Consume` is itself the wait, until it has reached a state. `TestPorts.Reserve` hands out ports for
brokers that have to know each other's addresses before they start: from below the range the system gives out by
itself, and each once per process. Ports picked by binding port 0 and closing it again were handed to the next one
that asked, which is why the cluster tests ran one collection after another; they run in parallel again.

### A produced batch's records are checked before they are appended (#323)

The Kafka produce path took a batch for its frame, its codec and its checksum, and appended it. What the header
says of the records, and the records, were taken on trust: a client could write a control batch — a transaction's
commit or abort marker — or a batch that counts other records than it holds, or records whose offset deltas are out
of order, which every reader of the log computes offsets from. A batch is now checked as Kafka's LogValidator checks
it and refused with `INVALID_RECORD`: magic 2, a count that is the last offset delta plus one, no control batch, a
sequence where there is a producer id; every record there in full with the offset deltas 0 to count-1 in order, and
with a key where the topic is compacted. The response names up to three records at fault (`RecordErrors`) and says
why (`ErrorMessage`), from Produce version 8. A refused batch does not advance its producer's sequence.

A compressed batch is decompressed for the check, as Kafka's broker does. Measured on an 8 KiB batch of 128 records:
1 µs uncompressed, 2.7 µs behind Snappy, 4.2 µs behind LZ4, 12.7 µs behind Zstandard, 19.8 µs behind gzip; the
checksum over the same batch is 0.5 µs, the whole produce path on the file engine 125 to 150 µs. Record timestamps
are not checked against a bound yet.

### A record without a key is refused for a compacted topic on every produce path (#329)

The check above reads a batch a client wrote. The native protocol, gRPC with its REST form, the message browser's
REST produce (`/admin/messages`), the GraphQL `produceMessage` mutation and the cross-topic transactions are handed
keys and values and write the batch in the broker, and did not ask: a record without a key reached a compacted
topic through them, where compaction has no place for it. Each refuses it now, before anything is appended, with
its own error: the native protocol with the new error code `InvalidRecord` (24) — for `ProduceBatch` as the
partition's error —, gRPC with the new `INVALID_RECORD` (39) in the response status, the message browser with 400
(a batch is refused as a whole), GraphQL with an error of code `INVALID_RECORD`, and a cross-topic transaction when
the write is added, not at its commit. A key of no bytes is no key on these paths.

A native `ProduceBatch` for a partition another broker leads, or whose log directory is offline, wrote the
partition's index into the answer and neither its error nor its offset, so the answer could not be read; it answers
`NotLeader` for the partition.

### What an MQTT, AMQP or WebSocket client publishes is a record (#333)

The MQTT, AMQP and WebSocket adapters handed the bytes a client published to the log as if they were a Kafka
record batch. The log writes a base offset and a checksum into a batch header's places, so what was stored was the
payload with its first bytes overwritten, and no record a consumer of any protocol could read. On the way out the
adapters and the queue view did the reverse: each batch of the log, header and all, was one message's body, and
counted as one offset however many records it held. A payload is now the value of one record of a batch the
broker writes, and a delivered message is a record's value, with the record's own offset, key and timestamp:

- MQTT: the MQTT topic is the record's key. A publish the log does not take is not passed on to subscribers, and a
  publisher that asked for an acknowledgement is told why.
- AMQP: the routing key is the record's key. A refused publish is logged; AMQP 0.9.1 answers a publish only in
  confirm mode, which the adapter does not have.
- WebSocket: `key` of a produce message is the record's key, which was dropped; a consumed message carries the
  record's key and timestamp, where the timestamp was the time of delivery. A refused produce is answered with
  `unknown_topic`, `not_leader` or `invalid_record`.
- Queue view: every record of a batch is a message, a transaction's markers are none, and a message sent to the
  dead-letter topic is a record there.

The three adapters now ask what the other produce paths ask: a topic that does not exist is created only where
`AutoCreateTopics` is on, a partition another broker leads is not written to, and a compacted topic takes no
record without a key. They still write to and read from partition 0 alone.

**Breaking for hosts of the adapters:** `MqttProtocolAdapter`, `AmqpBrokerAdapter` and `WebSocketProtocolAdapter`
take an `IPayloadProducer`, which the broker registers; the MQTT adapter no longer takes a `LogManager`. What these
adapters wrote before is not readable as records and is not converted.

### A deposed leader of the metadata log sends nothing in the term that deposed it (#342)

A leader that learned of a newer term from one node's answer could send the next node its entries under that newer
term, which another node leads: the request was put together after the node's lock was let go, from the term the
node had by then, and whether it still led was not asked. The node that led the newer term took it for a second
leader of its term ("Election safety violated"), followed it, and replaced entries it had committed with the
deposed leader's. A node now sends entries only while it leads, under the term it leads, and an answer to a request
of a term it no longer leads changes nothing but the term. Found by the tests for #341, where a leader cut off with
an uncommitted entry came back to a cluster that had moved on.

### A node that has not heard that it is a voter gives its vote (#344)

A node refused a pre-vote and a vote when it was no voter by its own log. A node that was added to the voters while
it could not be reached goes by the voters before its addition, and when the others needed its vote — the leader
failed, or voters were removed since — it refused, nobody was elected, and it never learned that it votes: that comes
with a leader's entries. The quorum had no leader for good. A node now answers a candidate whether or not it is a
voter by its own log, as the Raft dissertation and KRaft have it; a candidate asks the voters of its own log and
counts no other answer. Found by the chaos run over voter changes (#343).

### A leader steps down when its own removal commits, whoever waits for it (#345)

A leader that removed itself from the voters stepped down after the request's wait for the commit. A removal that
committed after the request had timed out left a leader that was no voter, for as long as it ran. The step down now
follows the commit of the voter set that leaves the leader out.

### DescribeQuorum is what Kafka's tools read (#340)

`kafka-metadata-quorum.sh describe` did not work against a Surgewave cluster, for four reasons. DescribeQuorum was
not in the ApiVersions answer, so Kafka's admin client did not send it. A request that was sent could not be
parsed: its header was read without its tagged fields, and the connection was closed. The response had the layout
of versions 0 and 1 only. And every broker answered from what its own Raft node held, which on a follower is
nothing of the others — only the leader of the metadata log knows how far each replica is.

DescribeQuorum is now advertised in versions 0 to 2 and answered by every broker with the leader's view; a broker
that does not lead asks the leader. Version 2 names the voters with the endpoint the log is replicated over. The
voters are those the Raft node has, whether or not each has registered as a broker; a replica the leader has not
heard from in its term has offset -1 where it had 0, and the leader's own last fetch is -1 where it was the
current time. While no leader answers, the partition's error is `NOT_LEADER_OR_FOLLOWER`. The embedded runtime
did not answer the request at all and does now.

### A request in a version the broker does not advertise is refused (#322)

Every Kafka API but ApiVersions was read whatever its version: a request above the maximum the broker advertises
was read with the newest layout it knows, which for a version with new fields reads them as something else. Such a
request, and one below the advertised minimum, is now refused before its body is read and its connection closed, as
Kafka's broker does (KAFKA-21160). The versions ApiVersions answers and the versions a request is held against are
one table. A client that asks ApiVersions first, as every Kafka client does, is not affected; a client that sends a
fixed version outside the advertised range was answered before and is disconnected now.

### The shipped broker fences a broker that has gone silent (#325)

The embedded runtime asked on a timer whether a broker's session had run out; the host of the shipped binary never
did, so a broker that crashed stayed unfenced there for good. It asks now, and a broker the controller has not heard
from for the session timeout is fenced in the metadata log. The timeout and the shortest time a broker stays fenced
were fixed at 20 and 6 seconds in both hosts, and the shipped broker ignored the second; they are the settings
`BrokerSessionTimeoutMs` and `BrokerMinFencedDwellMs` now. DescribeCluster names a fenced broker only to a client
that asks for them (`IncludeFencedBrokers`, KIP-1073), as Kafka's broker does; it named them to every client.

### A fenced broker leads nothing, is not placed on first and is not named to clients (#326)

Only DescribeCluster asked whether a broker was fenced. Leaderships moved by the failure detector alone, which
hears whether a broker answers on its connection; Metadata named every registered broker, and the replicas of a new
topic were placed on all of them alike. The fence now drives what it drives in Kafka:

- A fenced broker is not elected, and when a broker is fenced the controller elects another in-sync replica for
  what it leads. Where there is none the partition has no leader until the broker is unfenced; it stays in its
  ISRs, which are the partition leader's to keep.
- The replicas of a new topic and of new partitions are placed on unfenced brokers. A fenced one gets a replica
  only where the unfenced do not carry the replication factor, never the first replica, which leads, and it starts
  outside the ISR. A cluster whose brokers are all fenced places nothing.
- Metadata names the unfenced brokers. DescribeCluster still tells of the fenced ones to a client that asks.
- A broker reports itself ready, and accepts its clients, once the controller has unfenced it — not once it is
  registered. The heartbeat that unfences it is sent when its registration is applied, not an interval later; on
  two brokers started together that is 0.1 to 0.3 s.
- The coordinators' topics are created once enough unfenced brokers are there for their replication factor.

The failure detector and the broker session stay two mechanisms: the detector still takes a broker that does not
answer out of its ISRs and moves what it leads, on its own timeout.

### A client's own assignment, a restarted broker and a broker that has not registered yet (#334)

Three places still took a fenced broker as any other:

- A replica assignment of the client's (CreateTopics, CreatePartitions) whose first replica is fenced: the new
  partition was led by it. It is led by the first of its replicas that is not fenced, and starts with the unfenced
  ones in sync; the replicas stay in the client's order, so the first is still the preferred leader. An assignment
  with a partition whose replicas are all fenced is refused with `INVALID_REPLICA_ASSIGNMENT`, as Kafka refuses it.
- A broker that restarts registers anew and starts fenced, which no fence entry says: what it led before it went
  stayed with it until the failure detector noticed. The controller moves it when the registration is applied.
- A broker the cluster knows from `ClusterNodes` alone, before it has registered, was taken as unfenced: replicas
  of a new topic were placed on it first, and it could be elected. It is fenced until it registers and is unfenced.

### Which brokers are fenced is in the metadata log (#320)

A broker's fence state was known to the controller alone, and there only for brokers that had sent it a heartbeat.
Every other broker held every registered broker to be fenced, the controller held itself to be — it registers itself
and sends itself no heartbeat — and a new controller started with everyone fenced: DescribeCluster reported it so.
The controller now writes each fencing and unfencing to the metadata log, as Kafka's does, and every broker applies
it; the controller unfences itself when it takes office. Only the controller lets a broker's session run out, and a
broker that becomes the controller gives the brokers it knows a session from then.

### CreatePartitions adds the partitions to the cluster, not to the broker asked (#321)

In a cluster, CreatePartitions added the new partitions to the log manager of the broker that took the request and
to nothing else: no other broker learned of them, and they had no replicas, no leader and no in-sync set. A request
for more partitions now goes through the controller into the metadata log, as a topic's creation does, from whichever
broker is asked, and is answered once that broker knows the partitions. The new partitions have the replication
factor of the topic's partition 0, as Kafka's controller gives them (KAFKA-21252); a client's own placement of them
is honoured and checked against it. Refused, as Kafka refuses them: a count that is not an increase
(`INVALID_PARTITIONS`), a placement that does not fit (`INVALID_REPLICA_ASSIGNMENT`), a replication factor the
cluster has too few brokers for (`INVALID_REPLICATION_FACTOR`). A broker without a cluster is unchanged.

### The packages with an open advisory, and the rest that was out of date (#174)

`Microsoft.Bcl.Cryptography` moves to 10.0.16 ([GHSA-jhxf-6qff-p2jg](https://github.com/advisories/GHSA-jhxf-6qff-p2jg),
through `Microsoft.IdentityModel.Tokens`), `System.Net.Http.WinHttpHandler` to 10.0.16
([GHSA-8965-ccpx-x224](https://github.com/advisories/GHSA-8965-ccpx-x224), through `ApacheThrift`) and
`Microsoft.AspNetCore.Grpc.JsonTranscoding` to 10.0.16
([GHSA-r8j6-g85r-97q8](https://github.com/advisories/GHSA-r8j6-g85r-97q8)), with every other `Microsoft.AspNetCore.*`,
`Microsoft.Extensions.*` and `System.*` 10.0.x dependency. The Kafka client the compatibility tests run against is
`Confluent.Kafka` 2.16.0.

### The Control UI asks for no asset it does not have (#280, #361)

The page linked a stylesheet of its own components, of which there are none, and a language file Monaco no longer
ships; both were 404 on every load. A test holds every local link of the page against the app's static web assets.
`Z.Blazor.Diagrams` stays below 3.0.5, whose assets a 10.0 SDK does not read.

### The coordinators' topics are created however the brokers arrive (#184)

The controller creates `__consumer_offsets`, `__transaction_state` and `__share_group_state` once enough brokers are
unfenced, and looks again for each one that is. A broker unfenced while it was looking was dropped: the controller
had counted two of three brokers for the first topic, the third arrived, the other two topics were created and the
first never was, so no consumer group had a coordinator until another broker registered. It now looks once more when
it was asked meanwhile. This is what `ControllerFailoverTests` failed on now and then.

### A second broker's failure is found while the first is handled (#257)

The failure detector waited for the controller to have dealt with a failed broker, one commit per partition, before it
looked at the next peer. It now reports every failure when it finds it; the controller goes on handling them one after
the other. A handler that throws is logged and does not end the detector.

### An ACL's host can be a network (#128)

The host of an ACL is matched as a network where it is written as one: `10.0.0.0/8`, `2001:db8::/32`. It was compared
as text, so such an ACL never matched anybody, and a deny on a network denied nobody. An IPv4 client of a dual-stack
listener is matched by its IPv4 address. An ACL whose network cannot be read is refused over Kafka, the native protocol
and REST; one already stored allows nobody and denies everybody. See `docs/security/acl.md`.

### Embedded brokers with memory storage do not meet in one directory (#292)

A broker added with `builder.AddSurgewave()` and `Storage` `Memory` wrote its cluster id to `./surgewave-data` like one
that keeps its data. Two of them started together in one process failed on each other's temporary file, and later ones
shared a cluster id nobody had given them. Unless `DataDirectory` names a directory, such a broker now has a temporary
one of its own, deleted when it stops.

### `partitions elect-leader` elects (#297)

The native `ElectLeader`, and with it `surgewave partitions elect-leader`, answered success without asking the
controller. Any broker now hands the request to the controller. The Kafka, native and gRPC forms go by the same rules,
which are Kafka's: a preferred election has the partition's first replica lead, or changes nothing where that replica
is not in sync or not available (`PREFERRED_LEADER_NOT_AVAILABLE`; the first in-sync replica was taken for it before);
an unclean one elects only where no live broker leads; everything else is `ELECTION_NOT_NEEDED`. The command names the
partitions that needed no election and ends with exit code 1 when one could not be held.

### The Kafka wire client's requests can be read by a broker (#248)

The client id in the request header was written as a compact string by most encoders; it is an int16-length string in
every header version. Many encoders also wrote the classic body under a flexible version, left out fields newer
versions have, or wrote no header at all (`ApiVersions`, `SaslHandshake`, `SaslAuthenticate`). One shared header writer
now serves all of them, and every advertised version of every request is written, read by the broker's own reader and
held against Kafka's schema. A Fetch from version 15 on names a follower in the `ReplicaState` field.

### An unexpected exception is the broker's failure, a refusal is the client's (#300)

The native protocol answered every `InvalidOperationException` with `InvalidRequest` and the exception's own words,
whatever threw it, and logged nothing. What a request is refused for now has types of its own (`TopicExistsException`,
`UnknownTopicException` and others, all still `InvalidOperationException`s) and its own codes: deleting an unknown topic
is `TopicNotFound`, a config change no controller took is `NotController`, a write to a cross-topic transaction that
ended is `CrossTopicTxnInvalidState`, one without a key for a compacted topic is `InvalidRecord`. Everything else is
`InternalError` and in the broker's log. A request between brokers whose handling throws is answered; it used to end the
connection.

### `ValidateOnly` answers what the request itself would (#246)

CreateTopics and CreatePartitions with `ValidateOnly` make every check the request itself makes: brokers that are not
registered or are fenced, more replicas than brokers, a topic the cluster has and this broker hosts no replica of. The
answer names the partition count and replication factor the topic would get. A broker in controlled shutdown is given no
new partition to lead, and an assignment that names it alone is refused by the controller, as Kafka's does.

### Every Kafka request is held to a version the broker reads (#327)

An API the broker takes without advertising it was read whatever its version. Each now has a range, held like the
advertised ones and checked field by field against Kafka's message schemas: WriteTxnMarkers 1-2, AlterPartition 0-3,
BrokerRegistration 0-4, BrokerHeartbeat 0-2 and UpdateRaftVoter 0. The check found AlterPartition 2 and 3 and
WriteTxnMarkers 2 laid out differently from Kafka's; they are Kafka's now. AlterPartition's answer carries the ISR in
every version, which a version below 3 answered as empty.

APIs that had a reader and no handler are not read any more, and neither are Vote, BeginQuorumEpoch, EndQuorumEpoch
and FetchSnapshot: no broker sends them, and the layouts were not Kafka's. The connection is closed, as for any API the
broker does not have. Their request and response types are gone from `Kuestenlogik.Surgewave.Protocol.Kafka`.

### The License page shows the broker's edition (#136)

`GET /api/license/status` sent the edition as a number, which Control does not read, so the page showed the Community
edition without a provider whatever the broker had. The edition goes out by its name, `Community` or `Enterprise`. A
licence provider is found behind a type of its assembly that cannot be created; such a type hid it before.

### A damaged length in the metadata log is not taken for a torn write (#295)

An entry whose length had changed on the disk and pointed past the end of the file was cut off with every entry behind
it, as the end of a write the crash tore. Where the entry itself is whole, or the next one stands behind it, the log is
now refused as it is for any other damage, and left as it is for whoever repairs it. An entry is looked up by its place
in the log and not by a search from its start.

### The CLI prints into a pipe on Linux's own console

With `TERM=linux`, as on a machine's text console, `surgewave ... | grep` and `surgewave ... > file` got nothing for
every command that does not write JSON itself: the terminal does not say how wide it is there, and a width of 0 was
taken at its word. It is 80 columns now.

### A client gives up on a broker it cannot reach, and goes to the next (#43, #241)

`BootstrapServers` takes a comma-separated list everywhere: producer, consumer, client builder, streams, connect, LINQ and
the CLI. A client connects to the first broker of it that can be connected to. Most of these stopped with a parse error
on a list before, or used only its first entry. After a lost connection the producer, the consumer and the clients
inside streams, connect, the gateway and Control go on to the next broker. The sends that were waiting when the connection
went still fail, because it is not known whether the broker wrote them. `SurgewaveNativeClient` does this only with
`AutoReconnect = true`; calling its `ConnectAsync` again after a loss works as well.

How long to try is one limit over all attempts and brokers, one minute unless set: `ConnectTimeoutMs` on the producer and
consumer options, `WithConnectTimeout` on the client builder, `ConnectTimeout` on `SurgewaveNativeClient`. When it is
reached the client throws a `BrokerUnreachableException`, which names the brokers and the last failure. The CLI takes
it from `--timeout`, which it used to ignore while connecting.

A client builder left to detect the protocol waits for a broker that is not there yet, up to the same limit. It used to
return a Kafka client in that case. It still falls back to Kafka where something answers that does not speak the native protocol.

### Groups over the native protocol rebalance as Kafka's do (#42, #310)

- A join is answered once every member of the group has joined again, and a sync once the leader has distributed the
  partitions. Until now both were answered at once, and two consumers that started together could both read a partition.
  A member that goes silent is dropped after its session timeout.
- While a request waits for the rebalance, or for records in a long poll, the other requests of its connection are
  carried out. Heartbeats no longer wait behind a fetch.
- `SurgewaveConsumer` joins beside the consumer's own loop: a `ConsumeAsync` with a short timeout returns in time and the
  next one goes on with the same join. A member without a partition waits for one instead of failing, a consumer comes
  back into its group after a broker restart, and the group takes on partitions a topic is given later.
- Disposing a consumer whose broker does not answer takes five seconds at most.

### The Confluent.Kafka wrapper connects when it is used, and tells of the real partitions (#45, #242)

- `Build()` of the producer, the consumer and the admin client returns without a broker, as Confluent.Kafka's does. It
  used to wait for the connection, and failed where there was none.
- A consumer's `Assignment` and its assigned, revoked and lost handlers have the partitions its group gave it. Until now
  `Subscribe` reported partition 0 of each topic, whatever the consumer really read. The handlers are called from
  `Consume()`, and offsets can be committed from the revoked handler.
- `Subscribe` replaces the subscription, `Unsubscribe` and `Close` leave the group, `Pause` and `Resume` do what they say,
  `Position` is the next offset to consume, and `Offset.Beginning` and `Offset.End` can be assigned and sought.
- `Produce` sends and reports messages in the order they were given, and `Flush` waits for them. It returned before they
  were sent.
- A broker that cannot be reached is the non-fatal `Local_AllBrokersDown`; it was reported as fatal.

### The Kafka wire consumer returns every record of a fetch

`ConsumeAsync` of a client with `UseKafkaProtocol()` returned the first record of a fetch and dropped the others, so
records that were fetched together were skipped. It now returns them one after the other, and commits only what it has
returned. A short timeout is honoured as well; every partition was waited for half a second.

### Native consumers got transaction markers, and lost the headers of compressed batches

- The markers that end a transaction were delivered to native consumers as messages with a 4-byte key. They are skipped.
- A compressed batch, from a Kafka producer say, was answered without the headers of its messages. The client then
  misread everything after the first message.
- `SurgewaveConsumer` jumped to the end of the partition when retention had deleted the offset it was at, and left out
  the messages that were still there. It goes on at the first of them.

### Push subscriptions deliver messages

`SurgewaveStreamingConsumer` received nothing from a broker: each push carried its high watermark and message count
twice, and the client did not read the headers. Both sides now agree, and pushed messages have their headers. Update the
broker and the client together if you use subscriptions.

### A consumer of committed records waits for offsets that a transaction still holds (#44)

OffsetFetch ignored `RequireStable` (KIP-447), which Kafka clients set when they read committed records. A consumer that
took a partition over while a transaction had offsets for it got the offset before, and processed again what that
transaction then committed. It is now answered `UNSTABLE_OFFSET_COMMIT`, on which the client asks again. Over the native
protocol FetchOffset can ask for the same, and TxnOffsetCommit can carry the member and its generation, so that the
offsets of a member the group has replaced are refused.

### Connect sources with `ExactlyOnceSupport` write in their transaction (#44)

The records of a source task were written by an ordinary producer, and the transaction around them held nothing: a
consumer of committed records saw a batch that had failed halfway. They are part of the transaction now. A batch
whose transaction fails is written again until it is committed, where it was dropped before; with a dead letter queue
it goes there after `DlqMaxRetries` attempts. A record that names its partition is written there.

### Native client: a broker that is there and does not answer

A request to a broker whose process was halted, or whose handler never returned, waited for as long as the client ran:
keep-alive is answered by the operating system. A connection now counts as lost once something has waited on it and
nothing has arrived for two minutes (#301). `ResponseTimeout` on `SurgewaveNativeClient` and `ResponseTimeoutMs` on the
producer and consumer options set another time. A wait the request asked for does not count: the client sends a ping
after half of the time, and a working broker answers it while the fetch or the join goes on waiting.

- **Several streaming consumers on one client** each get their own records. The second used to take the first one's
  and drop them, and disposing one left the other without any.
- Pushed records arrive in the order the broker sent them, and all of them before `Records` says why the connection
  ended. They could overtake each other.
- Subscribing on a connection without pipelining, which never delivered a record, fails with a `NotSupportedException`.
- `SurgewavePrefetchingConsumer` tells its caller when the broker refuses a fetch: at once where asking again would not
  help, such as a topic that does not exist, and after 30 seconds otherwise. It asked again every 100 ms, forever.
- Without pipelining, an answer to another request ends the connection with an `IOException`. It was an
  `InvalidOperationException` that left the connection standing, out of step.

A handler registered with `ISurgewaveTransport.RegisterPushHandler` is now called by the connection's reader, in order,
and must not block.

### A `sticky` group shares its partitions with a member that joins (#132)

`sticky` and `cooperative-sticky` kept every partition where it was, whatever the balance: a member that joined a
group whose partitions were all assigned got none. They now balance the partitions and move only as many as that
takes. `uniform`, the name of Kafka's own server-side assignor, is known; it was taken for `range`.

### A KIP-848 group notices that its topics changed (#132)

A group with `group.protocol=consumer` was only assigned anew when a member joined, left or changed its subscription.
Partitions added to a topic, or a topic created after the group had subscribed to it, were read by nobody until then.

### A producer is told its own timestamp, not the broker's (#328)

The answer to a Kafka produce request carried the broker's time as the append time for every topic. A client takes
that for the record's timestamp, so `RecordMetadata` and delivery reports named a time the record does not have. It is
-1 now, as Kafka's, unless the topic has `LogAppendTime`.

### Log compaction no longer damages the segments it rewrites

A compacted topic was damaged once a closed segment was compacted:

- Records lost their headers, and got timestamps read from the wrong place in the batch header. The same wrong
  timestamps decided how long a tombstone stays.
- A batch that was compressed was read as if it were not, so its records were never compacted.
- An aborted record could supersede a committed one.
- The segment's file was swapped under the open segment. The broker went on with the old file's index, so reads could
  return nothing or the wrong batch, and after a restart the end of the segment could be cut off.

Records that stay are now copied as they are, transactions are honoured, and the segment is swapped with its indexes
while reads go on. An offset in a gap reads on from the next record there is, also at the end of a segment. A follower
of a compacted log ends at the same offset as its leader. The log start offset is kept across a restart, for compacted
topics and after DeleteRecords alike.

A segment that an earlier version compacted is not repaired: its headers are gone. See
[Log Compaction](../features/compaction.md).

### A broker with MQTT enabled starts on a host without IPv6

The MQTT listener opened an IPv6 socket on every host. Where IPv6 is switched off, as in many containers, that failed
and took the whole broker down with it. Such a host now gets the IPv4 listener alone.

### A batch larger than a consumer's fetch is delivered

With file or object storage, a batch that was larger than what a consumer asked for came back as nothing, every time:
the consumer stood still without an error. The first batch of a fetch is now returned whatever its size, on every read
path, as Kafka does (#303). A read over several segments no longer ends in the middle of a batch.

### A Kafka API that is offered is served, and one that is not is never answered in the wrong shape (#249)

A broker that runs alone advertised APIs whose handlers exist only in a cluster, and answered them with a two-byte
error that no client can read. `AlterPartitionReassignments`, `ListPartitionReassignments` and `ElectLeaders` now
answer there as a cluster of one does. A request no handler takes closes the connection, as a Kafka broker does, and a
broker that offers an API without a handler says so in its log when it starts.

### A deleted topic is gone from the whole cluster, and stays gone

A deletion took effect on the broker that was asked, and nowhere else. The other brokers kept the topic and its data, and
the metadata log kept the topic: it was back, empty, after a restart, and until then no topic of the same name could be
created. This held for a single broker as well. The deletion is now an entry of the metadata log, whichever broker and
protocol it was asked by. Every broker deletes its replicas and their files when it applies the entry, also one that was
down at the time.

Beside a topic's data there is now a file `topic.id`, as Kafka keeps `partition.metadata`: a broker that starts reads its
metadata log from the front, and tells by it the data of a topic from that of a deleted one with the same name.
`DeleteTopics` version 6 takes a topic by its id, which was read and ignored, so the request was answered with nothing.

A topic that was deleted with an earlier version may be listed again after the upgrade, without its records on the
broker it was deleted from. Delete it once more.

### A fetch of a topic that is not there is answered so

A consumer that fetched a deleted topic got an empty answer without an error, and went on asking for good. It gets
`UNKNOWN_TOPIC_OR_PARTITION`, or `UNKNOWN_TOPIC_ID` where it names the topic by its id, and refreshes its metadata. (#247)

### A Java producer's transaction hung when another broker led the partition (#338, #358)

With transactions V2 the coordinator raises the producer's epoch after every transaction. The leader of a partition on
another broker hears of it with the next batch, and answered that batch with `UNKNOWN_PRODUCER_ID`. The client retried
until the transaction timed out. A newer epoch is now taken, and starts at sequence 0.

### Asking for a topic's metadata no longer creates it against the client's or the broker's will

A Kafka client's Metadata request created every topic it named, also for a client that forbids it
(`allow.auto.create.topics=false`, every admin client) and on a broker with `AutoCreateTopics` off. Describing a topic
that is not there created it. It is answered `UNKNOWN_TOPIC_OR_PARTITION` now.

### Groups of the new protocols are deleted, and take offsets while stopped

`DeleteGroups` deleted the offsets of a consumer group (KIP-848) or streams group that was running, and left the group
itself. It refuses a group with members now (`NON_EMPTY_GROUP`), and removes the state of one without. `OffsetDelete`
refuses a topic a member subscribes to. Offsets an admin client sets for such a group while it is stopped are taken
instead of refused with `UNKNOWN_MEMBER_ID`.

### A failed Kafka request is answered with an error (#288)

A request whose handling failed closed the connection. It is now answered the way Kafka answers it: with the API's own
response, `UNKNOWN_SERVER_ERROR` for the whole request where the API has a place for that, and else for each topic,
partition, group or resource the request named; a timeout inside the broker is `REQUEST_TIMED_OUT`, which clients retry
on. The connection stays, and the requests after it are served. What went wrong is in the broker's log and not in the
answer. The responses are derived from Kafka's message definitions, for every API and version the broker takes.

A client can tell the difference: a Java client takes a closed connection as one to retry on, and
`UNKNOWN_SERVER_ERROR` as the end of that request, as it does with a Kafka broker. The connection is still closed where
there is no such response: for a request that cannot be read, a produce with `acks=0`, a login, `DescribeLogDirs` before
version 3, and what a broker that is stopping leaves behind.

### Writing to a Kafka topic that does not exist is refused

A produce over the Kafka wire to a topic or a partition that is not there was acknowledged: the append created a log no
topic had, and every consumer was told the topic does not exist. It is `UNKNOWN_TOPIC_OR_PARTITION`, as with Kafka. A
Kafka client asks for a topic's metadata before it writes, which creates the topic where `AutoCreateTopics` is on, so
only a client that skipped that step sees a difference. Surgewave's own Kafka wire client skipped it and now asks.

The offsets of a KIP-848 or streams group that has committed none yet are answered `GROUP_SUBSCRIBED_TO_TOPIC` on a
delete while a member reads the topic, not `GROUP_ID_NOT_FOUND`.

### A read that met two segments being compacted failed

A read of a partition log that is compacted at that moment starts again where a segment was closed under it, but it did
so only once. A compaction replaces the closed segments one after the other, so on a busy broker the second attempt could
meet the next one, and the fetch failed. It now goes on until it has read.

### A commit that meets the abort of a timeout does not end a Kafka Streams application

A transaction the coordinator aborts for its timeout stays prepared until every partition has its marker, for seconds
where a leader has just gone. A commit that arrived in that time was answered `INVALID_TXN_STATE`, which is fatal to the
producer: a Kafka Streams instance shut down. It is answered `CONCURRENT_TRANSACTIONS`, as Kafka does, and
`PRODUCER_FENCED` once the abort is complete, from which the application recovers.

### A transaction ended while a broker fails is completed

When a broker fails, `__transaction_state` takes no record until its replica is out of the in-sync set. A transaction
that was committed or aborted in that time stayed prepared for good: its producer was answered
`CONCURRENT_TRANSACTIONS` from then on, and consumers of committed records stopped before its records. The same
happened where the client went away while its transaction ended. The coordinator now records the outcome as soon as it
can and completes the transaction, and no partition gets a marker before the outcome is recorded.

### A share group's configs can be set and read over the Kafka protocol (#193)

The shipped broker refused every change of a share group's config with "Share-group coordinator not available on this
broker", and `DescribeConfigs` did not know groups, so `kafka-configs.sh --entity-type groups` failed before it tried a
change. Both work now. `AlterShareGroupOffsets` moves the group's epoch on, as Kafka does since KAFKA-20910.

### Following Apache Kafka between October 20 and November 30, 2026

The changes in Kafka's trunk that concern a compatible broker were checked and followed; the full list is in
`docs/upstream/kafka-trunk-2026-10-to-11-relevance.md` (#319). New with this release:

- **Share groups**: `ShareFetch` with `MaxRecords` 0 applies its acknowledgements and brings no records; it used to bring
  100. The limit holds over all partitions of the fetch, no longer for each of them, and each fetch of a session begins
  with the next partition, so a busy partition does not hold up the others.
- **Consumer groups (KIP-848)**: the server assignor is the one most members ask for. The last heartbeat to name one used
  to win, so a group whose members disagreed was assigned anew again and again.
- **Lookup by timestamp**: never an offset below the log start after `DeleteRecords`, and of several batches written in
  the same millisecond the first one. It used to be the last one, so a consumer that started from a timestamp could miss
  records.

### A consumer that disappears during a long rebalance gives its partitions back

In the classic group protocol a member whose join was held for longer than its session timeout had no session timeout
afterwards. If it then went away without leaving the group, it kept its partitions until the next rebalance, and nobody
read them. A member's session now starts anew when its join is answered or given up, as in Kafka. (#337)

### A change of the controller does not create a topic twice

A controller that had just taken office did not yet know the last entries its predecessor had written. A topic created in
those was created again under another id, and brokers that held data of the first refused to serve the second. Each new
controller creates the internal topics if they are missing, so `__share_group_state` was the one seen. The controller now
applies its predecessors' entries before it creates, extends or deletes a topic. (#258)

### A metadata change that takes long to apply does not hold up the controller quorum

A broker applied the entries of the metadata log under the lock its votes and heartbeats need. A topic of fifty
partitions took a loaded machine up to 210 ms, longer than the shortest election timeout. The entries are applied
outside that lock now, and a leader goes on with its heartbeats meanwhile. The metadata offset a broker reports is the
last entry it has applied. (#360)

### A broker with a failed disk gives up its leaderships, whatever the controller does meanwhile

The controller moved the partitions off a broker with a failed log directory once, with the first heartbeat that reported
it. What it could not move then stayed: a partition whose other replicas were out of sync at that moment, or everything
the controller had not come to before it lost its office. It now tries again with every heartbeat. A controller whose own
disk failed kept its partitions too, as it sends itself no heartbeat; it now moves them to the other brokers. (#312)

### Connections between brokers recover after a failed request

- Over TCP one request at a time has a connection between two brokers. When one failed and gave the connection up, a
  request that waited for its turn waited for good: a controller stopped sending that broker the metadata log until one of
  the two was restarted. The waiting request is told now, and connects anew. (#283)
- A connection that had died was handed out once more instead of the new one made in its place. (#278)
- A follower checks that a fetch response answers the request it sent. (#283)
- A controller that is deposed by a broker with a newer term waits an election timeout before it campaigns again. (#278)

### Topic changes keep to the time the client allows

`CreateTopics`, `CreatePartitions` and `DeleteTopics` waited for the next controller for as long as the connection lived.
They answer `REQUEST_TIMED_OUT` after the request's `timeoutMs` now, as Kafka does; the change may still come about. (#283)

### Every broker lists and describes the topics of the whole cluster (#299)

The native topic list and metadata, `DescribeConfig`, the gRPC topic list and description (`/v3/topics`) and the
GraphQL topics and cluster info answered from the asked broker's own replicas: a topic it held none of was missing, so
`surgewave cluster status` counted differently on every broker. They answer for the cluster now. The native metadata
names every live broker and each partition's leader instead of the asked broker alone, and the gRPC description names the
leader, the replicas and the in-sync replicas, which were always broker 0.

The offsets of a described partition are its leader's. A broker asks the leaders for them over the replication port
(`InterBrokerLeaderOffsets`, at most three seconds); where a leader does not answer, it falls back to its own copy.
A leader of an earlier release does not know the request, so that is the case for its partitions until it is upgraded.

### An unclean election is one decision, and a cluster-wide default for it (#298)

The new leader of an unclean election and the ISR it alone is were two entries of the metadata log; a controller that
lost its office between them left the ISR changed and the old leader named. They are one now. A broker of an earlier
release reads the leader of such an entry and keeps the old members in its view of the ISR until the leader reports the
next change, so finish the upgrade before you rely on it.

The log alone says who leads: a leader it names that a reassignment has taken out of the partition meanwhile changes
nothing, where each broker elected some other replica by itself before.

New broker setting `UncleanLeaderElectionEnable` (default `false`): what holds for the topics that do not set
`unclean.leader.election.enable`. `DescribeConfigs` answers it for brokers and topics. The native metadata names a
partition without a leader with the error `NotLeader`. See `docs/clustering/failover.md`.

### Fenced brokers are left out where clients are routed, and out of balance plans (#336)

The native metadata and gRPC `GetMetadata` sent clients to fenced brokers; they name only live, unfenced ones now, as
Kafka's Metadata does. The operator's lists name every broker and say which are fenced: `surgewave cluster nodes`, the
native broker list and gRPC `BrokerInfo` (`is_alive`, `is_fenced`).

Balance plans moved replicas onto fenced brokers. They leave them out now, and leave the partitions such a broker holds
where they are, so a restart during an analysis moves no data. A decommission plan could name a broker twice, and was
refused as invalid; it does not any more.

While every broker is fenced, creating a topic answers `INVALID_REPLICATION_FACTOR` ("All brokers are currently fenced"),
as Kafka does, instead of asking the client to retry. On the controller, an older fence entry of the metadata log no
longer takes back a newer decision for a moment.

### The shipped broker stops its services in one place, and in one order (#311)

Several services of the shipped broker were stopped by two owners: the cleanup at the end of the host, and the container
that created them. The cleanup is now the one place that decides the order, and it runs before the host is disposed, so
the container finds each service stopped. A service that fails to stop is reported, the services after it are stopped
all the same, and the process ends with exit code 1; before, the first failure ended the process with the logs still
open. The replica fetchers, the geo-replication services, the tiered storage manager, the Connect worker, the streams
runtime and the native client's batching producer and prefetching consumer can be disposed a second time without an
exception.

### The end of a move and the last fetch of a mirror are told, not looked for (#332)

A reassignment plan was found over up to ten seconds after its last move ended, and a planned promotion of a mirror topic
looked at the replication lag every 500 ms. Both now wait for what they wait for: the end of a move, and the next fetch.
`ReassignmentConfig.ProgressCheckInterval` still sets how often the progress of a plan under way is brought up to date. A
plan whose first moves were refused and whose last one succeeded is reported as failed; it was reported as completed. What
stays on a timer is periodic work: heartbeats, the check for brokers whose heartbeats stopped, and the balance check.

### A test waits on its broker's signals for topics and groups (#330)

`SurgewaveRuntime` lists the classic groups it coordinates in `ConsumerGroups` and tells of a change of them in
`ConsumerGroupsChanged`. `Kuestenlogik.Surgewave.Testing` waits on these and the broker's other signals with
`WaitForTopicAsync`, `WaitForTopicGoneAsync` and `WaitForGroupMembersAsync` on the runtime. `TestWaitHelpers`, which asks
through an admin client every 100 ms, stays for a broker the test does not hold.

### Closing the logs waited up to 30 seconds for itself (#335)

A writer goes on in the call of the write worker that tells it the outcome. One that closed the broker's logs from
there — an embedded broker stopped right after a produce — made the worker wait for itself until 30 seconds were over.
It no longer does.

### MQTT, AMQP, WebSocket, gRPC, REST and GraphQL write and read whole topics (#335)

The adapters of these protocols wrote every record to partition 0, and read no other. They share one producer now,
with these rules:

- A record with a key goes to the partition Kafka's own clients choose for the key; one without a key to partition 0.
- Where another broker leads the partition, the record is handed on to it over the inter-broker port, with the new
  request `InterBrokerForwardRecords`. Before, it was refused, or written to a follower's log.
- A topic that does not exist is created only where `AutoCreateTopics` is on, a partition the topic does not have is
  refused, and so is a record larger than the topic allows. gRPC, REST and GraphQL did not ask.

AMQP and WebSocket consumers, and queue views, get the records of all partitions. They wait for the next record
instead of polling for it, hold back the records of an open transaction, and do not deliver those of an aborted one.

What else changed by protocol:

- **AMQP**: message properties and the `headers` table are record headers, and arrive with the message. Publisher
  confirms (`confirm.select`) are answered with `basic.ack` or `basic.nack`. `basic.qos` and `basic.cancel` are
  answered; a client waited for that forever. What a consumer did not acknowledge is redelivered when its channel
  closes. A body larger than the frame size arrives, and so does an empty one.
- **MQTT**: user properties, content type, response topic and correlation data are record headers.
- **WebSocket**: a consumed message has its `headers`, `topic:partition` names one partition's start in `offsets`,
  and a client that closes is noticed at once.
- **Queue views**: a dead letter keeps the key and the headers of its message.

**What to look at when upgrading.** Records with a key that these protocols write to a topic of several partitions no
longer all land in partition 0, so a consumer that read only that partition misses some. REST placed keys with a hash
of its own, and uses Kafka's now: a key may go to another partition than before. During a rolling upgrade, a broker
of the earlier release does not take records handed on to it, and the publish is refused.

### The broker's own records reach their partition's leader in a cluster (#233)

Audit events, client telemetry, captured changes (CDC), dead letters of nacked messages and the writes of cross-topic
transactions were appended to the log of the broker they arose on. In a cluster of more than one broker, another
often leads the partition: the records were on no replica then, and no consumer read them. They are handed to the
leader now, as those of a producer are. Where no leader takes them, an audit or telemetry record is logged as not
written, and a captured change or a transaction fails.

The topic of a key-value bucket is led by the broker the bucket was created on, which serves it. A bucket created by
an earlier release stays as it is, with its entries in that broker's own log where another leads the topic; create it
again to have them replicated and readable by a consumer.

### Every listener binds the address it is given (#293)

The AMQP, MQTT, PostgreSQL and QUIC listeners were on every interface, whatever the broker was told. Each has a
`BindAddress` now, and follows the client listener without one: `Surgewave:BindAddress`, or `Surgewave:Host`. With
neither set, or with `0.0.0.0` as in the container images, nothing changes. **A broker with one address in either
setting serves these protocols on that address alone now**; give the adapter a `BindAddress` of its own to have it on
others.

- With `Surgewave:GrpcUseTls=true` the HTTP endpoint keeps the host of its URL. It was on every interface.
- The server of interactive queries is on loopback for the host `localhost`. It was on every interface.
- The webhook trigger of Connect takes a `host`.
- The replication listener keeps its own `ReplicationBindAddress`, and binds every IPv4 interface without one: the
  other brokers may be on another network than the clients.
- On Windows, a QUIC listener is on every interface whatever address it is given. That is MsQuic's.

### A broker says when it is out of touch with the cluster (#263)

A broker reported ready once, when it had caught up with its metadata log after the start, and for good.

- `/health/ready` and `/health` answer 503 again while the broker is fenced, and once it has not heard from the leader
  of the metadata log for `BrokerSessionTimeoutMs` (20 seconds). A cluster that has lost its quorum has no ready
  broker, so a load balancer that goes by the probe has nowhere to send clients until the quorum is back.
- A broker whose client port is taken exits with code 1. It logged the failure and ran on, live and never ready.
- A broker that waits for a quorum says so every 30 seconds instead of once. `InitialBrokerRegistrationTimeoutMs` lets
  it give up: it then exits with code 1, as Kafka's does after `initial.broker.registration.timeout.ms`. The default,
  0, waits for as long as it takes, as before.

### The cluster id is checked in elections too, and hosted brokers form a cluster (#245)

- A voter with another cluster's id took part in the elections of the metadata log and could win them. It names its id
  when it asks for a vote now, and a voter of another cluster refuses it without taking over its term. A broker that
  has no id yet, or is of a version before this one, votes and is voted for as before.
- AddRaftVoter, RemoveRaftVoter and UpdateRaftVoter compared the cluster id of a request with the configured one, so a
  broker without `ClusterId` in its configuration accepted any. They go by the id in the metadata log.
- Of `Cluster` in the options of `AddSurgewave()` only `ClusterId` reached the broker. `Enabled`, `Nodes`,
  `ReplicationPort` and `Rack` do as well now, and the new `ControllerQuorumVoters`, which a cluster of more than one
  broker needs. **A host that has `Enabled` set and other brokers in `Nodes` ran as a cluster of its own until now**; it
  joins them with this version, and does not start without `ControllerQuorumVoters`.

### A broker with a failed log directory gets no new partitions and leads none (#244)

- A partition whose only in-sync replica was on the broker stayed with it: Metadata named it, and every client got a
  storage error. The partition has no leader now, as when its broker fails, until the broker is restarted with a working
  directory. A topic with `unclean.leader.election.enable` is led by the replica that is left.
- New topics and partitions are placed on the other brokers first. Where those do not carry the replication factor, the
  broker gets the last replica, outside the ISR.
- The controller ignores a failed directory the broker is not registered with, and says so in its log.

### The controller passes over a broker that makes no replication progress (#238)

A broker that answers its heartbeats and neither serves nor follows anyone was elected and given replicas as any other,
unless it noticed itself that its log directory had failed. The controller infers it from the ISRs in the metadata log:
who is in sync with nobody for `BrokerSessionTimeoutMs`, where the brokers it shares its partitions with are in sync
with others, gets no new leaderships and replicas while there is another broker for them. It keeps what it has. A
restarted broker that takes longer than that to catch up is passed over until its first replica is in sync.

### The installed broker reads its configuration (#279)

The `.deb`, `.rpm` and MSI packages installed a configuration file that the broker did not read, or one without its REST
endpoint: health and REST were on `http://localhost:5000`. Now the documented file is the one in use,
`/etc/surgewave/appsettings.json` on Linux and `C:\Program Files\Surgewave\broker\appsettings.json` on Windows, and an upgrade
keeps your changes to it.

- **The packages listen on the machine itself only.** Set `BindAddress`, `Host` and the `Kestrel` URLs to open the broker
  to others; [Running as a Service](https://github.com/Kuestenlogik/Surgewave/blob/main/docs/setup/standalone.md#running-as-a-service)
  names them.
- The Windows service answers the service control manager. Before, Windows ended it as not started.
- The systemd units give broker and Control UI a `/tmp` of their own; with a read-only one the broker stopped at its start.
- The packages name OpenSSL and ICU as dependencies.
- A broker with the default listener starts on a host without IPv6.
- CI installs all three packages and checks the running broker.

### TLS from PEM files, a switch in the Helm chart, and a CLI that finds a broker without TLS (#280, #284)

- **PEM certificates.** `Surgewave:GrpcCertificateKeyPath` and `Surgewave:Security:CertificateKeyPath` name the key of a PEM
  certificate, as certbot, cert-manager and a Kubernetes TLS secret hold it. Before, only a PFX was read.
- **Helm.** `security.tls.http.enabled` with `security.tls.certSecret` serves REST and gRPC over HTTPS and switches the
  probes, the ServiceMonitor and the Control UI with it; `security.tls.caKey` names a private authority. `certSecret` was used
  by nothing before.
- **The container's health check** accepts the certificate the broker is configured with. Under a self-signed certificate or
  a private authority the container was unhealthy while the broker served its clients.
- **The CLI** asks port 9093 over HTTPS or HTTP, whichever the broker serves, where no `--broker-url` is given. It asked over
  HTTPS only, so every command that uses REST failed on a broker without a certificate, which is how brokers are shipped.
- The page Settings / Config Validation of the Control UI asks the broker at `Broker:ApiUrl`.
- **Pages of the Control UI that answered 500.** SQL, Settings and Connector Health read the browser's storage before there
  was a browser. Roles, Create Topic and Intent Topic answered 500 with authentication off; they now say that they need a
  role. Signing out with authentication off returns to the start page.
- **The Control UI's plugin pages find the broker.** They took `localhost` for its host, whatever `Broker:ApiUrl` said, and
  uploads went to port 5000. The native protocol is now expected at the host of `Broker:ApiUrl` on port 9092 unless
  `Surgewave:Host` and `Surgewave:Port` say otherwise. Without a broker the pages answer after five seconds; they took a minute.
- The code editor of the pipeline designer loads its modules; they were asked for at an address that does not exist.
- A broker with TLS on a host without QUIC says that HTTP/3 is not served. The image no longer names port `9094/udp`: it holds
  no `libmsquic`.
- The docs give port 9093 for REST, health and metrics and 9094 for gRPC.

### Growing a cluster with Helm, and the Compose services that could not be reached (#274)

- **Raising `broker.replicaCount` on a running release is safe.** It restarted the brokers with a longer list of voters, so
  that two old brokers and three new ones could each elect a leader. The chart now keeps the voters the cluster was formed
  with; the new brokers get a vote with `surgewave cluster raft add-voter`. Taking brokers away needs
  `broker.confirmRemoval=true`. Where the chart is rendered without the cluster (Argo CD, `helm template`), set
  `broker.initialVoters` before you change the number.
- **`deployments/scripts/upgrade.sh` keeps the values of the release.** With one `--set` it put all others back to their
  defaults, the number of brokers among them. It needs Helm 3.14.
- **Compose.** Gateway, Connect worker and marketplace of `docker-compose.yml` start and answer: the gateway stopped for want of
  a certificate and looked for the broker on `localhost`, as the worker did, and the marketplace listened on another port than
  the one published. They are under the profile `local`, since no release publishes their images; the broker and the Control UI
  come from the published ones.
- The gateway serves HTTPS on 8443 where a certificate is configured. The Connect worker reads
  `Surgewave:Connect:BootstrapServers` and `ASPNETCORE_URLS`.
- The Control UI's probes ask `/health/live` and `/health/ready` instead of a page that asks the broker.
- The ServiceMonitor scrapes each broker once; it selected every service of the release.

### The licence of every project is written down and checked (#178)

[MODULE_LICENSES.md](https://github.com/Kuestenlogik/Surgewave/blob/main/MODULE_LICENSES.md) names the licence of every
project and why. CI fails for a project without a row, for one with another licence than its row, for a client library, contract
or SDK that is not under Apache-2.0, and for an Apache-2.0 project that references one under another licence. No licence changed:
everything in this repository is under Apache-2.0, as ADR-011 says.

### The schema registry's default compatibility mode has an effect (#147)

`Surgewave:SchemaRegistry:DefaultCompatibility`, and `SchemaRegistry:DefaultCompatibility` of the standalone registry, were read
and dropped: every registry started with `BACKWARD`. They are now the global mode until one is set through the API; a mode that was
set and stored wins.

`builder.AddSurgewaveSchemaRegistry()` of `Kuestenlogik.Surgewave.Hosting` registers the same services as the broker does, so that
`app.MapSurgewaveSchemaRegistry()` can serve its API. Before, it was a store alone, and its options `CompatibilityMode` and
`Storage` had no effect. An unknown value for either is refused at the start. `Storage = "File"` without a directory stores under
`./data/schemas`.

### A nacked message was reported as routed to the DLQ when it was not

A nack past `MaxRetries` was answered `RoutedToDlq` whatever became of the message: with the DLQ topic missing and
automatic creation off, or with the append to it failed, the broker logged an error, forgot the message and told the
consumer that it was in the DLQ. The nack is now answered as a retry, and the next one tries the DLQ again. On a
cluster that also met a DLQ topic the broker had not heard of from the metadata log yet.

### A move that had just begun could be reported as cancelled

The follower of the partition moves looked at the moves under way and then at its reports. A move
that began in between had a report and was not among the moves, so it was reported as `Cancelled`
while it went on, and as such to the plan it belonged to. The reports are read first now.

### A read-committed fetch could fail while a transaction ended

A fetch that asked for the last stable offset of a partition in the moment its last open
transaction ended was answered with an internal error. The end of a transaction could fail the same
way, when two of them ended on a partition at once.

### Connectors and pipelines survive their worker, and deleted ones do not come back (#282)

- The deletion of a connector could not be stored over the native protocol, which the worker in the
  broker uses: the connector was back after the next start. Over the Kafka protocol the opposite
  happened: a worker that was stopped in an orderly way deleted all its connectors.
- A new configuration for a connector was ignored by `PUT /v3/connectors/{name}/config`, which only
  restarted the connector with the old one, or did nothing on a standalone worker. A hot deploy of a
  pipeline changed it in memory, where no task saw it. The connector is restarted with the new
  configuration now, and that is stored. If it does not start with it, it goes on with the old one.
- A connector whose configuration cannot be stored is not created, and a store that cannot be read
  fails the worker's start. The worker went on without the connectors and pipelines in it before.
- The nodes of a pipeline are stored with the pipeline only. A broker that had crashed started them
  twice, and marked the pipeline as failed.

### The quorum calls know their caller over gRPC (#355)

`DescribeQuorum`, `AddRaftVoter` and `RemoveRaftVoter` took every caller over gRPC for `User:anonymous` without an
address, in the question for its rights and in the audit log; only the REST form saw the user of the token. A user with
the right was refused over gRPC, and the audit log did not name who had asked.

### ListOffsets over gRPC and REST finds the offset at a timestamp (#355)

`ConsumerService.ListOffsets` answered a timestamp with the start of the partition, whatever the timestamp was. It
answers with the first record at or after it, and with the end of the partition where there is none, as Kafka's
`ListOffsets` does.

### A follower of the metadata log confirms only entries that are its leader's

A follower answered the leader with the end of its own log, and committed up to there, also where the request said
nothing about its last entries. Entries of a deposed leader that were still to be cut off could count for those of the
new one, and be applied on that follower. It now confirms and commits what the request has shown to be the leader's.
The creation time of a topic is the time its creation was asked for, on every broker, and no longer the time the broker
last read the log.

### Every package says what it is (#65)

Thirty-four packages were published with NuGet's placeholder "Package Description". They describe themselves now, and a
project that is packed without a description fails the build with `SURGEWAVE0065`. The packages of the schema registry
have carried their final names, `Kuestenlogik.Surgewave.Schema.Registry.Client`, `.Serdes.<Format>` and
`.Handlers.<Format>`, since they were renamed; the documentation no longer names the old ones.

### The schema registry takes the formats it documents, and subjects with a slash

A schema of the type MSGPACK, CBOR, HYPERION, MEMORYPACK, ORLEANS, BOND, THRIFT or CAPNPROTO was taken for Avro and
refused as invalid, so the serializers of those formats could not register theirs. The broker and the standalone registry
take the schemaless ones now, and any registry those whose handler it is given. A type nobody knows is refused by its
name, over REST and over the native protocol, where it was taken for Avro as well. A subject with a slash in its name was
kept with the slash escaped.

### A setting changed at runtime takes effect and can be taken back (#70)

`log.retention.ms` was accepted and did nothing: it sets the retention now, in whole hours. Removing an override left the
overridden value in place until the restart; the configured one is back at once.

### Saving alert rules no longer undoes somebody else's change

The page *Alerts* wrote its whole list of rules or channels when it was saved, and with it took back what another user had added
or changed since the page was opened. That is kept now. A list that could not be stored is reported instead of
*Alert rules saved*. (#67)

### The gateway passes on headers, timestamps and errors

The gateway dropped the headers and the timestamp of every record, sent over gRPC, REST or WebSocket, and the headers of every record it
read. It keeps them now. Errors of the brokers carried the number of another one, `UNKNOWN_MEMBER_ID` arriving as
`INVALID_REPLICATION_FACTOR`, or were all `UNKNOWN`; they have the codes the broker's own gRPC API gives. A stream of
`Consume` takes `-1` and `-2` for the end and the beginning, holds to `max_records`, and goes on behind the end of a transaction.
When the topics of a cluster cannot be listed, the call fails instead of answering that there are none. (#145)

### The native client sends the timestamp it is given

`At(...)` on a message builder of the native client was taken and never sent, and the builder with types dropped the headers as well. Both
arrive now, and `SendMessagesAsync` sends several messages with a timestamp each. A broker of an earlier version ignores
the timestamps and writes its own time. (#145)

### gRPC: a record without a partition, and a rebalance under way

`GrpcProducer` sends partition `-1` where the caller names none, and the broker refused the record. The key decides now, and without one it is
partition 0; the answer names the partition. A member of a group that has to join again is told
`REBALANCE_IN_PROGRESS`, which was `UNKNOWN`. (#145)

### Control's pages for tenants and data products speak the plugin's API (#35, #36)

Both pages said that the browser keeps their data, while nothing kept it. They use `/api/tenants` and `/api/data-mesh` of
the broker now, as the plugins for multi-tenancy and data mesh provide them, and say so where the broker has no such
plugin. A tenant is created with its ID, a namespace with partitions, replicas, retention and principals; both were refused
before, and the dialog stayed open without a word. Products are published, deprecated and removed from the page. An error
of the broker is shown. The setting is `Surgewave:Tenancy:Enabled`; the documentation had `Surgewave:MultiTenancy:Enabled`.

### The Schema Registry answers over the native protocol

`client.Schema` of the native client was answered `Unknown opcode` by every shipped broker: the handler was there, and
nothing gave it the registry. It is now the registry REST and gRPC serve. A broker that runs none, or that forwards to
an external one, answers `SchemaRegistryDisabled`. Where the REST API takes a bearer token
(`Surgewave:Security:RestApiAuth:Enabled`), the native protocol is refused with `AuthorizationFailed`, since it has no
way to carry one.

### A stream writes a topic in the format it is told

`Produced<TKey, TValue>` could be made and given to nothing: a stream wrote its own format, which is JSON as soon as a
value has been mapped, and always to the partition of the key. `To(topic, produced)` and `To(topicExtractor, produced)`
take it, with its serdes and its partitioner. A type of your own that implements `IStream<TKey, TValue>` has to add
the two methods. The guide named `Serdes.Int()` and `Serdes.Long()`, which are called `Int32()` and `Int64()`.

### A plugin of Control brings its own assemblies

A plugin for Control that came with an assembly Control does not have was passed over, with a line at debug level: its
directory was not looked in. It is now. What Control has itself still comes from Control, so a copy of it next to the
plugin does no harm, and a plugin that cannot be loaded is named in a warning.

### Protobuf schemas are read as their compiler reads them

The Schema Registry refused a `PROTOBUF` schema that comes as a compiled descriptor in Base64, "no message, enum, or
service definitions found". It is the form a client registers that has only the generated type. It is accepted now, and
follows the same rules as the text of a `.proto` file, also as a version after one. The registry gives a schema back in
the form it was registered in.

The compatibility check took the fields of all messages of a file for the fields of one. With two messages, or one in
another, it compared the number 1 of one with the number 1 of the other: a change could pass, and a schema with the
same field name in both was refused as invalid. Each message is now compared with its own earlier version. **A message
that is removed is no longer backward compatible, and one that is added is no longer forward compatible**, as in
Confluent's registry; `BACKWARD` is the default. Also read now: comments, map fields, and fields of a `oneof` in a
version that is compared. A field number used twice and a block that is not closed are refused.

### A record for a topic created a moment before is not an internal error

A native client that produced to, fetched from or asked for the offsets of a topic another client had just created could be
answered `InternalError`: the broker did not know the topic yet, asked for its creation, and took the answer that it
exists for a failure of its own. The broker now waits for the topic, which is on its way through the metadata log, and
answers `NotLeader`, which clients ask again on, where it does not come.

### Lists in the configuration are the lists that are written

`"SaslMechanisms": ["PLAIN"]`, as the documentation has it, kept the broker from starting: the value was added to the
default, and PLAIN was there twice. `["SCRAM-SHA-256"]` left PLAIN switched on beside it. The same went for
`Security:OAuth2:AllowedAlgorithms`. **If you relied on PLAIN beside another mechanism, name both.**

### ACLs over REST on a broker without an ACL file

Creating or deleting an ACL over REST answered 500 on a broker without `Security:AclFile`, though it was done. The
ACLs of such a broker are kept in memory, as those made over Kafka are.

### Every public member has a doc comment (#185)

IntelliSense and the API reference now say something about every public type and member of the libraries: around 8,900 members had no doc comment, among them the requests and responses of both protocols, the error codes and operations of the native protocol, the settings of the broker, and the streams DSL. From now on the build fails when a public member comes without one, or when a doc comment names only some of the parameters.

The comments also say where a member does not do yet what its name promises, such as `DataFrameWriter.Save`, which prints what it would write, and `BrokerConfig.UseChannelPipeline`, which the broker does not read.

### `acks=all` in a quiet cluster takes milliseconds, not a second

A record written with `acks=all` to a replicated partition was answered after about a second where nothing else was
written. A follower paused for 500 ms before each fetch, and a record is committed with the fetch after the one that
brought it, which is how the leader learns that the follower has it. The leader now holds a fetch it has nothing for
until a record is appended or `ReplicaFetchWaitMaxMs` has passed, and a follower that has stored something asks again
at once. With three brokers on one machine a record takes about 3 ms.

`ReplicaFetchWaitMaxMs` and `ReplicaFetchMaxBytes` were documented and had no effect; both are now used, with the
defaults followers already went by (500 ms, 1 MiB). `ReplicaFetchWaitMaxMs` has to lie between 10 and 5000. A
follower no longer waits for ever for a leader whose host is gone without closing the connection, and it no longer stores what
a broker sends for a partition that has another leader by then. Brokers of the previous version can be in the cluster during
the upgrade: a leader that answers at once is asked every `ReplicaFetchWaitMaxMs`, as before.

### A paused cluster link stores nothing more

A fetch that stood at the remote cluster when a link was paused still stored what was written there within
`FetchIntervalMs` after the pause. A mirror could so be promoted without `409 Conflict` although the pause was meant
to hold it back. What such a fetch brings is now dropped, and fetched again when the link is resumed.

### The batching producer of the native client keeps what it was given

`SurgewaveBatchingProducer` dropped the messages that were still queued when it was disposed. It sends them now, and `DisposeAsync`
returns once the broker has answered. `FlushAsync` returned as soon as the messages were on their way; it now waits for the
answer as well, and throws when a message nobody waited for was not written. Such a failure was lost before.

### gRPC consumers no longer get records of open or aborted transactions, nor the same records again

`Consume`, `ConsumeStream` and `Fetch` of the gRPC `ConsumerService` handed out whatever the log held, the records of a
transaction that was open still or had been aborted included. They now hand out committed records alone, as the WebSocket and
AMQP protocols do. Other faults of the same reads are gone with it:

- A batch was handed out whole, with the records before the offset asked for, and one with more records than `max_records`
  was sent again and again without end.
- A read that found only transaction markers never got past them.
- `ConsumeStream` took the offsets `-1` (end) and `-2` (start) literally, and an acknowledgement of an earlier record sent
  the later ones again.

`Fetch` answers with a new field `next_offset`: the offset to go on from, also where the records that follow are not for a
client.

### Log compaction of single topics

The native request `TriggerLogCompaction` named topics, but the broker compacted every topic, and so did the gRPC and gateway
calls that name partitions. They now compact what they name and refuse a topic that does not exist. The broker also answered
the native request in a form its own client could not read, so that `surgewave logs compact` failed after the work was done.
The CLI has a new option `--topic`, and the client an overload of `TriggerLogCompactionAsync` that takes the topics.

### Memory storage: a partition takes records after its first full segment

The batch that filled a segment in memory was refused, as it reached past the segment's size. The segment was not full without
it, so no further batch of that size was taken either: a partition stopped at 1 GB, or at the topic's `segment.bytes`.

### Settings for lagging replicas and the segment size take effect

`ReplicaLagTimeMaxMs`, `ReplicaLagMaxMessages` and `LogSegmentBytes` were read by nothing. They now have the effect they
describe, also when changed while the broker runs; a segment size applies to partitions opened from then on. The defaults
stay as they were in effect: 30 seconds, 10,000 records and 1 GB. The documentation named other ones for the first two.

### A stopped node no longer writes its metadata log

A Raft node that had just taken a snapshot said it was stopped while it was still writing `raft-log.bin` anew without the
entries the snapshot covers. Where the next node started on the same directory in the same process, as an embedded broker that
is restarted does, the file could replace what that one had written, and the log was damaged. The stop now waits for the disk.

### The storage engines find their data after a restart

A broker or embedded runtime on SQLite, LMDB, RocksDB, S3 or the object store started empty after a restart, although
the data was there: only files named `*.log` were taken for segments. A topic went on at offset 0, over what it had.
`ILogSegmentFactory` has two new members with defaults, `FindSegments` and `DeleteSegments`; a factory whose segments are
files or directories named after their offset needs neither. Deleting a topic deletes its objects in S3 and in the
object store as well.

The engines themselves are fixed along the way:

- **SQLite** could not create a segment at all.
- **LMDB** kept its keys in the wrong order, so that reads left out batches, and reads and writes at the same time could
  fail. The batches an earlier version wrote are not read.
- **RocksDB** and **LMDB** write a batch and what they note about it in one step; after a crash the two could differ.
- **S3** and the **object store** dropped the batches of an upload that failed. They keep them, serve them, and try again.
  A listing of more than 1000 objects is read to its end.
- The **object store** kept the partitions of every topic under the same name, `partition/{n}`, so that topics overwrote each
  other. The names are `{topic}/{partition}` now; objects of earlier versions are not read. Its buffer is written to the
  store after `FlushInterval` also when nothing more arrives.

What each engine can lose when the process is killed: `docs/storage/index.md`.

### Users and rights given while the broker runs are there after a restart

- **SCRAM users** added with `AlterUserScramCredentials` (`kafka-configs.sh --entity-type users`) were in memory alone. The
  new setting `Security:ScramCredentialsFile` names a file they are kept in, with the derived keys and not the
  passwords. A change that cannot be written there is refused with `KAFKA_STORAGE_ERROR`.
- **ACLs** added or removed over gRPC and `/v3/acls` were not written to `AclFile`. They are, and a rule that is not valid is
  refused there as over the other APIs.
- A **pattern with a `|`** in it (`^(salaries|bonus)$`) was cut off at that point when the file was read, so that a denial no
  longer held. The file is replaced in one step now, so that a crash does not leave a part of it.
- Removing an ACL took all rules out for a moment. With `AllowIfNoAclFound` a denied client got through meanwhile.
- Where `AclFile` cannot be written, the answer says so instead of reporting success. A rule there is already is not
  added a second time.

## Breaking changes

### The quorum's calls need a right on a broker with ACLs (#347)

On a broker with `Surgewave:Security:AclEnabled`, `DescribeQuorum` needs `DESCRIBE` and the changes of the voters
`ALTER` on the cluster (`kafka-cluster`); they were open to every caller. Give the principals that run
`kafka-metadata-quorum.sh` or `surgewave cluster raft` the ACL, or make them super users.

`IAuditLogger` has a new member, `LogClusterEvent`; an implementation outside the repository has to add it.

### A produced message has a size limit

`max.message.bytes` was reported and not enforced: only the size of a whole request, 100 MB, bounded what a producer
could write. A message above the limit is now refused with `MessageTooLarge`. The limit is the topic's
`max.message.bytes`, or the new broker setting `MessageMaxBytes` (`message.max.bytes`), which defaults to 1048588 bytes
as in Kafka (#303).

**Who is affected:** producers of messages above 1 MB to a topic without `max.message.bytes`. Set it on the topic, or
raise `MessageMaxBytes` on the brokers. A topic whose `max.message.bytes` was set lower than what is produced to it is
affected too.

A Kafka client's batch is measured as it is sent, compressed or not. The native protocol, gRPC, REST, GraphQL, MQTT,
AMQP and WebSocket are measured record by record. The per-tenant `MaxMessageBytes` is still not enforced, as tenants are
not connected to the produce path at all.

The dynamic broker config `message.max.bytes` changed the request limit before. It changes the message limit now; the
request limit is `MaxRequestSize`, which is read when the broker starts.

### Unused types and references are gone (#147)

- `Kuestenlogik.Surgewave.Core.Lineage` is removed: a topic lineage graph that nothing recorded into. What reads and writes a
  topic is answered by the schema registry's impact analysis and by the pipeline lineage of the Control UI.
- `LogManagerWatermarkProvider` exists once, in `Kuestenlogik.Surgewave.Broker`; the copy in
  `Kuestenlogik.Surgewave.Core.Monitoring` is removed.
- `Kuestenlogik.Surgewave.Api.GraphQL` no longer brings the client library with it, and `Kuestenlogik.Surgewave.Control.Sdk`
  no longer the plugin contracts, only the core. A project that uses either through them references it itself. The marketplace
  is published without the Connect runtime.

### Producing over the WebSocket plugin takes the role that producing over REST takes (#352)

With `Surgewave:Security:RestApiAuth:Enabled` a token without the required role was refused `POST` on the REST API and
could write to any topic over `/ws/produce/{topic}`, since a WebSocket is opened with a `GET`. It is refused with `403`
now. A client that writes there needs a token with the role `surgewave-clients`; reading over `/ws/consume` and
`/ws/subscribe` still takes any valid token.

### Plugins are rebuilt against this version

The contract assemblies changed in ways a compiled plugin notices. Rebuild it; most plugins need no change to their code.
The full list is in the `PublicAPI.Unshipped.txt` of each assembly (#130).

- **Interfaces with new members**, which an implementation outside the repository has to add: `ITopicCreator`,
  `IQueueView`, `IQueueViewManager`, `IInFlightMessage`, `IBrokerConfigView`, `IPartitionLeadership`,
  `IShareGroupConfigStore`, `IConsumerGroupV2Coordinator` and `IStreamsGroupCoordinator`.
- **`IStreamsGroupCoordinator`** answers asynchronously: `Heartbeat` is `HeartbeatAsync` and `SweepStaleMembers` is
  `SweepStaleMembersAsync`. `StreamsGroupStatus` and `StreamsGroupPhase.Stable` are gone, and so are the warmup tasks of a
  member's description.
- **`ConnectionContext`** also names the listener. Taking it apart by position needs a fourth variable.
- **`PartitionLog`** and **`EphemeralPartitionLog`** have one more optional constructor parameter: a compiled call no
  longer finds the constructor, a rebuilt one does.

### Changes made at runtime are stored under the settings' own names (#70)

`dynamic-config.json` in the data directory has `DefaultNumPartitions` where it had `num.partitions`. A file of an earlier
version is read. A broker of an earlier version ignores the new names: after a downgrade, make the changes again.
`log.retention.ms` is refused unless it is a whole number of hours. With `Surgewave:Kafka:Enabled=false` the list of the
broker's settings has their own names.

### `NativeClient` is no longer a member of `ISurgewaveClient`

The interface moved to a package that does not know the native client. `client.NativeClient` still works, as an extension
property of `Kuestenlogik.Surgewave.Client`, and takes `using Kuestenlogik.Surgewave.Client.Native;`. Code that calls it has to be compiled again. An own
implementation of `ISurgewaveClient` drops the property, or implements `INativeClientSource` if it has a native client. (#115)

### Clients in dependency injection have a package without the broker

`AddSurgewaveProducer`, `AddSurgewaveConsumer` and `AddSurgewaveProducerFactory` are in `Kuestenlogik.Surgewave.Client.Hosting`, which brings
the client alone. They were in `Kuestenlogik.Surgewave.Hosting`, and with them an application that only sends and reads got the
whole broker. The namespace stays `Kuestenlogik.Surgewave.Hosting`, and that package still leads to them, so nothing has to change;
an application without a broker replaces the package reference. The two methods for the broker in the same host,
`AddSurgewaveProducerForEmbeddedBroker` and `AddSurgewaveConsumerForEmbeddedBroker`, moved to the class `EmbeddedBrokerClientExtensions`:
called as extension methods they compile as before, and an assembly compiled against the last version has to be compiled again. (#146)

### A token changes what its role is for, over gRPC as over REST (#66)

With `Surgewave:Security:RestApiAuth:Enabled` every change over REST took the administrator's role, and gRPC took any valid
token for everything. Now both ask the same: reading takes a token, a change the role of its area (`surgewave-topics`,
`surgewave-acl`, `surgewave-quotas`, `surgewave-schemas`, `surgewave-connectors`, `surgewave-pipelines`,
`surgewave-plugins`, as in Control) or the administrator's.

- An application that produces, commits offsets, joins groups or runs transactions over gRPC needs the new role
  `surgewave-clients` in its token. Without it, it is refused with `403`.
- A `POST` that only asks something, such as looking up a schema or checking its compatibility, no longer takes a role.
- A gRPC service of a plugin takes the administrator's role unless it says otherwise.
- The page with a broker's configuration in Control lets the administrator change it, no longer the role for topics. The
  broker would refuse the change.

[Tokens and Roles on the REST and gRPC API](../security/rest-api.md) lists what each role may change.

### Tokens on the REST and gRPC API need an audience (#68)

A broker with `RestApiAuth:Enabled` and no audience took a token for any other application of the same issuer, with a
warning in the log. It does not start any more. Set `Surgewave:Security:RestApiAuth:Audience`, or
`Surgewave:Security:OAuth2:Audience`, to the audience the issuer writes into the tokens for the broker.

Control does not start either with `Auth:Enabled` and no provider in `Auth:Providers`, where it used to answer some pages
with an error 500.

### An embedded broker with an unknown storage engine does not start (#206)

`SurgewaveRuntime` wrote files where `WithStorageEngine` or `AddSurgewave`'s `Storage` named an engine it does not have, and
for `zerocopy-memory` too. It now uses `zerocopy-memory`, and stops the start for a name nobody brought, as the
broker application does. Name `file` where files were meant, pass a log segment factory, or install the plugin of the engine.

### Mirror topics and cluster links (#7)

- `TopicMetadata.IsMirror`, `IsReadOnly` and `SourceLinkId` can no longer be set; they follow from the topic's
  configuration. `LogManager.CreateMirrorTopicAsync` makes a mirror and `StopMirroringAsync` ends it.
- A topic cannot be created with a configuration entry that begins with `surgewave.mirror.`.
- Producing to a mirror over Kafka is refused with `INVALID_REQUEST`, no longer with `TOPIC_AUTHORIZATION_FAILED`.
- `promote` answers 409 and leaves the topic a mirror when records are missing after the timeout. It promoted it, and
  they were lost. `failover` does that on purpose.
- A link of the broker's configuration cannot be deleted over REST (409): it was back after the next start.
- The classes in `Kuestenlogik.Surgewave.Clustering.GeoReplication` have other constructors and methods.
- Topics that an earlier version mirrored are ordinary topics after its restart, and stay so. To mirror them on, delete
  them, and the link makes them anew.

### The operator manifests are gone from this repository (#274)

`deployments/kubernetes/operator` (the `SurgewaveCluster` CRD, the operator's Deployment and RBAC, and an example
cluster) is removed. This repository has no operator source, and the registry has no operator image, so
`kubectl apply -k` installed a Deployment whose image could not be pulled. On Kubernetes, use the Helm chart or the
plain manifests in `deployments/kubernetes`; both are started and checked in CI.

### Kafka clients have to sign in, and every request takes its right

With `Surgewave:Security:SaslEnabled`, the broker served a Kafka client that never signed in, although `AllowAnonymous`
is `false` unless set. With `AclEnabled`, it held only producing, fetching and a few more requests against the ACLs:
anyone could create and delete topics, change configurations, read and change ACLs, join and delete groups.

- A client that does not sign in is disconnected on its first request. `AllowAnonymous: true` serves it as before.
- Every request of the Kafka protocol takes the right that Kafka asks for; [What is checked](../security/acl.md#what-is-checked)
  lists them. Look through your ACLs before the upgrade: a client that commits offsets needs `read` on its group, one
  that creates topics needs `create`. The broker logs each refusal with the principal and the request.
- `read`, `write`, `delete` and `alter` now include `describe`, and `alter-configs` includes `describe-configs`, as in
  Kafka.
- In a cluster with SASL or ACLs, brokers report in-sync replicas and write transaction markers over the replication
  port only. The replication port has to be open between all brokers, and closed to clients.
- The users in `Surgewave:Security:Users` sign in with SCRAM too, no longer with PLAIN alone: with only SCRAM on, nobody
  could sign in to add the first user. A password may contain colons; such an entry was ignored without a word.
- `IBrokerConfigView` has a new member, `AllowAnonymous`, for those who implement the interface.

### Clients of the native protocol have to sign in, and every request takes its right

On the same port, the native protocol asked for neither: with SASL and ACLs on, whoever spoke it read and changed
everything. It now asks for both.

- With `SaslEnabled`, `Surgewave.Client`, the `surgewave` tool, Connect, Streams, the gateway, Edge and Control need a
  user. [Client Configuration](../security/sasl.md#client-configuration) says where each of them has it. `AllowAnonymous: true`
  serves those without one as before. The clients for Python, Go and Rust cannot sign in yet.
- With `AclEnabled`, each request takes the right its Kafka counterpart takes;
  [In the native protocol](../security/acl.md#in-the-native-protocol) says what is different. Topic and group lists leave
  out what the client may not see.
- The Connect worker in the broker needs `Surgewave:Connect:SaslUsername` with SASL, and with ACLs. Without it, Connect
  stays off: the broker logs the reason as an error and answers requests for connectors with 503.
- `SurgewaveClientBuilder.WithSasl` reached Kafka clients only, and made the client use the Kafka protocol. It now signs in over
  the native protocol too. The Confluent-compatible client did not pass its SASL settings on at all.
- `surgewave acls` and the ACL methods of the native client were always answered `SecurityDisabled`. Had they been
  served, the client's numbers would have made a denial of every permission. `AclResourceType`, `AclPatternType`,
  `AclOperation` and `AclPermission` in `Kuestenlogik.Surgewave.Client.Native.Operations.Admin` now have the numbers of the broker; code that
  stored them as numbers has to convert them.
- `client.Topics.Create(...).ExecuteAsync()` ignored the broker's answer. It throws a `ProtocolException` now when the topic
  was not created, because it exists for example.
- The setup assistant wrote the key `SaslMechanism`, which the broker does not have. It writes `SaslMechanisms`, and an empty
  list `Users` to fill in.

### A page of another origin cannot open a WebSocket

A browser lets any page open a WebSocket to any address it reaches. The WebSocket plugin (`/ws`), GraphQL subscriptions and the
gateway did not look at which page it was, so one on the internet could read and write topics through the browser of someone
inside the network. All of them now refuse it with `403`, as the streams of the gRPC API do. Name the origins of your own
pages in `Surgewave:Security:WebSocketOrigins`, and in `Gateway:WebSocket:AllowedOrigins` for the gateway. Clients that are no
browsers are not affected.

### `MinTlsVersion` has an effect

`Surgewave:Security:MinTlsVersion` was read and not used: with `TLS13`, clients with TLS 1.2 were served all the same. It
now decides, for the client listener. Another value than `TLS12` and `TLS13` stops the start; it was taken for the default.
