# Configuration Reference

Complete reference for all Surgewave broker configuration options.

## Configuration File

Surgewave uses `appsettings.json` for configuration:

```json
{
  "Surgewave": {
    // Configuration options here
  }
}
```

## Core Settings

| Setting | Type | Default | Description |
|---------|------|---------|-------------|
| `BrokerId` | int | 1 | Unique broker identifier |
| `Host` | string | "localhost" | Name or address clients and the other brokers are told; also the address bound, unless `BindAddress` is set |
| `BindAddress` | string | unset | Address the client listener binds where `Host` is a DNS name (`0.0.0.0` for every interface) |
| `Port` | int | 9092 | Kafka protocol port |
| `GrpcPort` | int | 9093 | REST, health and metrics; gRPC as well with [TLS](../deployment/tls.md), on port 9094 without |
| `DataDirectory` | string | "./data" | Data storage path |
| `LogDirectory` | string | "./logs" | Log files path |

## Network Settings

| Setting | Type | Default | Description |
|---------|------|---------|-------------|
| `EnableDualMode` | bool | true | Enable dual-stack IPv4+IPv6 binding (see below) |
| `MaxConnectionsPerIp` | int | 100 | Max connections per IP |
| `SocketSendBufferBytes` | int | 102400 | Socket send buffer (bytes) |
| `SocketReceiveBufferBytes` | int | 102400 | Socket receive buffer (bytes) |
| `MaxRequestSize` | int | 104857600 | Max request size (100MB) |
| `MessageMaxBytes` | int | 1048588 | Max size of a produced message, unless the topic has its own `max.message.bytes` |

### Listeners for clients of different networks

A client bootstraps from one broker and is then told where every broker is. `Host` is one name, and clients inside
a container network or a Kubernetes cluster and clients outside of it reach the same broker under different ones.
`Listeners` gives the broker further client listeners, each with the address its own clients are told:

```json
{
  "Surgewave": {
    "Host": "surgewave-1",
    "BindAddress": "0.0.0.0",
    "Port": 9092,
    "Listeners": [
      { "Name": "EXTERNAL", "Port": 19092, "AdvertisedHost": "broker-1.example.com", "AdvertisedPort": 9092 }
    ]
  }
}
```

A client that connects to port 9092 is told `surgewave-1:9092`, one that connects to port 19092 is told
`broker-1.example.com:9092`, and each is told the addresses of its side for the other brokers as well. That is
Kafka's `listeners` and `advertised.listeners` with a listener per name, and holds for the Kafka wire protocol and
the native protocol.

| Setting | Type | Default | Description |
|---------|------|---------|-------------|
| `Listeners:N:Name` | string | - | The listener's name, the same on every broker of the cluster. `PLAINTEXT` is the broker's own listener and `REPLICATION` the one for the other brokers |
| `Listeners:N:Port` | int | - | The port it binds |
| `Listeners:N:BindAddress` | string | the client listener's | The IP address it binds |
| `Listeners:N:AdvertisedHost` | string | - | The name or address its clients are told; `{id}` in it is the broker id |
| `Listeners:N:AdvertisedHosts:<id>` | string | - | The same for one broker id, where the addresses follow no pattern |
| `Listeners:N:AdvertisedPort` | int | `Port` | The port its clients are told |
| `Listeners:N:AdvertisedPortPlusBrokerId` | bool | false | Adds the broker id to the advertised port: one address with a port per broker |

The last four let brokers share one configuration, as the pods of a StatefulSet do. As environment variables they
are `Surgewave__Listeners__0__Name` and so on.

- TLS, SASL and ACLs are the broker's and hold for all of its client listeners. A certificate has to name the
  advertised addresses of each.
- The brokers reach each other at `Host`, and forward there.
- A broker without a listener of that name is told with its `Host` and `Port`. That is the case while the listener is
  added to a running cluster, one broker after the other.
- REST and gRPC name the brokers with `Host` and `Port`.

### IPv4/IPv6 Binding

When `Host` is `"localhost"`, the binding behavior depends on `EnableDualMode`:

| `EnableDualMode` | Bind Address | Metadata Host | Accepts |
|------------------|-------------|---------------|---------|
| `true` (default) | `[::]:port` (IPv6Any, DualMode) | `localhost` | IPv4 + IPv6 |
| `false` | `127.0.0.1:port` | `127.0.0.1` | IPv4 only |

When `EnableDualMode` is `false`, the broker automatically advertises `127.0.0.1` in metadata responses instead of `localhost`. This prevents clients (e.g., librdkafka) from resolving `localhost` to `::1` (IPv6) and failing to connect.

**When to disable dual-mode:**
- Environments without IPv6 support (some Docker/CI configurations)
- When IPv6 DNS resolution causes connection timeouts
- Windows environments where dual-stack sockets behave unexpectedly

```json
{
  "Surgewave": {
    "EnableDualMode": false
  }
}
```

Using `SurgewaveRuntime` builder:

```csharp
await using var runtime = await SurgewaveRuntime.CreateBuilder()
    .WithIPv4Only()  // Sets EnableDualMode = false
    .Build()
    .StartAsync();
```

## Storage Settings

| Setting | Type | Default | Description |
|---------|------|---------|-------------|
| `StorageMode` | string | "File" | Storage backend: File, Memory, ZeroCopyWal, ZeroCopyMemory |
| `LogSegmentBytes` | long | 1073741824 | Segment size (1GB) |
| `LogRetentionHours` | int | 168 | Retention period (7 days) |
| `LogRetentionBytes` | long | -1 | Max bytes per topic (-1 = unlimited) |

## Topic Settings

| Setting | Type | Default | Description |
|---------|------|---------|-------------|
| `AutoCreateTopics` | bool | true | Create a topic a client asks for that is not there. A client that forbids it (`allow.auto.create.topics=false`, an admin client) never creates one |
| `DefaultNumPartitions` | int | 1 | Default partition count |
| `DefaultReplicationFactor` | int | 1 | Default replication factor |

### Record Timestamps

Three topic configs, as in Kafka, set at creation or with `kafka-configs`:

| Topic config | Default | Description |
|--------------|---------|-------------|
| `message.timestamp.type` | `CreateTime` | `LogAppendTime` has the broker stamp every batch with the time it appends it, whoever writes it; the producer's timestamps are not kept |
| `message.timestamp.before.max.ms` | `LogMessageTimestampBeforeMaxMs` | How far in the past a record's timestamp may be |
| `message.timestamp.after.max.ms` | `LogMessageTimestampAfterMaxMs` | How far in the future |

A Kafka client's batch with a record outside the bounds is refused with `INVALID_TIMESTAMP`, which names the record.
The bounds do not apply with `LogAppendTime`. The broker defaults are no bounds; Kafka refuses timestamps more than
an hour ahead since 4.0, which `LogMessageTimestampAfterMaxMs: 3600000` gives. `message.timestamp.difference.max.ms`,
which Kafka 4.0 removed, is accepted and has no effect. Topics with `storage.mode=disaggregated-stateless` are not
stamped.

### Per-Topic Configuration (via `cleanup.policy`)

| Policy | Description |
|--------|-------------|
| `delete` | Time/size-based retention (default) |
| `compact` | Keep latest value per key, whatever its age |
| `delete,compact` | Compact and also delete old data |
| `ephemeral` | Ring-buffer, no persistence (see below) |

### Ephemeral Topic Settings

| Setting | Type | Default | Description |
|---------|------|---------|-------------|
| `ephemeral.buffer.bytes` | long | 67108864 | Ring buffer size (64 MB). Supports units: `1MB`, `256MB`, `1GB` |

Ephemeral topics store messages in a fixed-size ring buffer. When full, oldest messages are evicted. Data does not survive broker restarts. Ideal for live dashboards, sensor telemetry, and cache invalidation.

## Producer Settings

| Setting | Type | Default | Description |
|---------|------|---------|-------------|
| `ProducerBatchSizeBytes` | int | 16384 | Batch size (16KB) |
| `ProducerLingerMs` | int | 5 | Linger time (ms) |
| `ProducerMaxBatchMessages` | int | 10000 | Max messages per batch |

## Native Protocol Settings

| Setting | Type | Default | Description |
|---------|------|---------|-------------|
| `NativeProtocolCompressionEnabled` | bool | true | Enable compression |
| `SimdBatchThreshold` | int | 1000 | SIMD optimization threshold |

## Channel Pipeline (High-Throughput)

| Setting | Type | Default | Description |
|---------|------|---------|-------------|
| `UseChannelPipeline` | bool | false | Enable channel pipeline |
| `ChannelWriteWorkers` | int | 4 | Write worker threads |
| `ChannelReadWorkers` | int | 2 | Read worker threads |
| `ChannelWriteBufferSize` | int | 10000 | Write buffer capacity |
| `ChannelWriteBatchSize` | int | 100 | Write batch size |
| `ChannelWriteBatchDelayMs` | int | 1 | Batch delay (ms) |

## Cluster Settings

| Setting | Type | Default | Description |
|---------|------|---------|-------------|
| `ClusterNodes` | string | "" | The brokers of the cluster, comma-separated, each `id:host:port:replicationPort` |
| `ControllerQuorumVoters` | string | "" | The brokers that vote on metadata, each `id@host:replicationPort`; required with `ClusterNodes` |
| `ClusterId` | string | generated | Cluster identifier. Unset, the first controller generates one and every broker persists it in `cluster.id` |
| `Rack` | string | null | Rack awareness identifier |

## Consumer Group Settings

| Setting | Type | Default | Description |
|---------|------|---------|-------------|
| `GroupInitialRebalanceDelayMs` | int | 3000 | How long the first consumer of an empty group waits for others before the group's first assignment, as Kafka's `group.initial.rebalance.delay.ms`. Each consumer that joins meanwhile extends the wait by as much, up to the group's rebalance timeout. 0 assigns at once |

The delay applies to the classic protocol only. The embedded runtime (`SurgewaveRuntime`) has none unless `WithInitialRebalanceDelay` sets one.

## Streams Group Settings

For Kafka Streams applications with `group.protocol=streams` (KIP-1071). They apply to every streams group.

| Setting | Type | Default | Description |
|---------|------|---------|-------------|
| `StreamsGroupSessionTimeoutMs` | int | 45000 | How long a member may stay silent before its tasks go to others (`group.streams.session.timeout.ms`) |
| `StreamsGroupHeartbeatIntervalMs` | int | 5000 | How often a member sends a heartbeat (`group.streams.heartbeat.interval.ms`) |
| `StreamsGroupNumStandbyReplicas` | int | 0 | How many copies of a stateful task's state other instances keep (`group.streams.num.standby.replicas`) |
| `StreamsGroupRackAwareAssignmentTags` | list | [] | The client tags (`client.tag.*` of the application) the copies are spread over (`group.streams.rack.aware.assignment.tags`) |

## Replication Settings

| Setting | Type | Default | Description |
|---------|------|---------|-------------|
| `ReplicationPort` | int | 10092 | Replication port |
| `ReplicationBindAddress` | string | unset | Address the replication listener binds; unset, every IPv4 interface |
| `MinInSyncReplicas` | int | 1 | Minimum ISR count |
| `ReplicaLagTimeMaxMs` | int | 30000 | A follower that has not fetched for so long leaves the ISR |
| `ReplicaLagMaxMessages` | long | 10000 | A follower that is further behind for 10 s leaves the ISR |
| `ReplicaFetchMaxBytes` | int | 1048576 | Max fetch size per partition (1MB) |
| `ReplicaFetchWaitMaxMs` | int | 500 | How long a leader holds a follower's fetch it has nothing for, 10 to 5000 |

## Raft Consensus (KRaft)

| Setting | Type | Default | Description |
|---------|------|---------|-------------|
| `RaftDataDirectory` | string | `<DataDirectory>/raft` | Raft log directory; unset, it follows `DataDirectory` |
| `RaftElectionTimeoutMinMs` | int | 150 | Min election timeout |
| `RaftElectionTimeoutMaxMs` | int | 300 | Max election timeout |
| `RaftHeartbeatIntervalMs` | int | 50 | Heartbeat interval |
| `RaftIsolationTimeoutMs` | int | 10000 | How long a controller that reaches no majority stays in office |
| `RaftVoterChangeTimeoutMs` | int | 30000 | How long a change of the voters may take where the request names no time |
| `RaftConnectTimeoutMs` | int | 3000 | How long a node tries to connect to another one of the quorum |
| `RaftRequestTimeoutMs` | int | 5000 | How long one attempt of a request between nodes may take |
| `RaftSnapshotEntries` | int | 10000 | How many applied entries lie between two snapshots of the metadata log; 0 takes none |
| `RaftSnapshotRetainedEntries` | int | 1000 | How many of the entries a snapshot covers stay in the log |

## Heartbeat Settings

| Setting | Type | Default | Description |
|---------|------|---------|-------------|
| `HeartbeatIntervalMs` | int | 3000 | Heartbeat interval |
| `HeartbeatTimeoutMs` | int | 10000 | Heartbeat timeout |
| `MaxHeartbeatFailures` | int | 3 | Max failures before disconnect |
| `BrokerSessionTimeoutMs` | int | 20000 | Time without a broker's heartbeat before the controller fences it |
| `BrokerMinFencedDwellMs` | int | 6000 | Shortest time a fenced broker stays fenced |
| `InitialBrokerRegistrationTimeoutMs` | int | 0 | Time a starting broker waits for the quorum and its registration before it exits; 0 waits for as long as it takes |

## Partition Reassignment

| Setting | Type | Default | Description |
|---------|------|---------|-------------|
| `ReassignmentThrottleBytesPerSec` | long | 50000000 | Not applied: replication is not throttled |
| `ReassignmentMaxConcurrent` | int | 5 | Most partitions one automatic rebalance moves |

## Auto-Rebalancing

| Setting | Type | Default | Description |
|---------|------|---------|-------------|
| `AutoRebalanceEnabled` | bool | false | Enable auto-rebalancing |
| `RebalanceCheckIntervalSeconds` | int | 300 | Check interval (5 min) |
| `RebalanceImbalanceThreshold` | double | 0.1 | Imbalance threshold (10%) |
| `AllowAutoLeaderRebalance` | bool | true | Allow leader rebalancing |
| `UncleanLeaderElectionEnable` | bool | false | Default of the topic config `unclean.leader.election.enable`; see [Failover](../clustering/failover.md) |
| `LeaderImbalanceCheckIntervalSeconds` | int | 300 | Leader check interval |

## Shutdown Settings

| Setting | Type | Default | Description |
|---------|------|---------|-------------|
| `ShutdownTimeoutSeconds` | int | 30 | Graceful shutdown timeout |

## Shared Memory Transport

| Setting | Type | Default | Description |
|---------|------|---------|-------------|
| `SharedMemory.Enabled` | bool | false | Enable shared memory IPC |
| `SharedMemory.BasePath` | string | (platform) | Shared memory base path |
| `SharedMemory.RingBufferCapacity` | int | 16777216 | Ring buffer size (16MB) |
| `SharedMemory.PollingStrategy` | string | "Adaptive" | BusySpin, Sleep, Adaptive |
| `SharedMemory.SpinCount` | int | 1000 | Spin iterations |
| `SharedMemory.IdleSleepMicroseconds` | int | 100 | Sleep duration |
| `SharedMemory.MaxClients` | int | 100 | Max concurrent clients |

## Quotas

| Setting | Type | Default | Description |
|---------|------|---------|-------------|
| `Quotas.Enabled` | bool | false | Enable quotas |
| `Quotas.ProducerBytesPerSecond` | long | 10485760 | Producer rate (10MB/s) |
| `Quotas.ConsumerBytesPerSecond` | long | 52428800 | Consumer rate (50MB/s) |
| `Quotas.ProducerBurstBytes` | long | 20971520 | Producer burst (20MB) |
| `Quotas.ConsumerBurstBytes` | long | 104857600 | Consumer burst (100MB) |

## Kafka Connect

| Setting | Type | Default | Description |
|---------|------|---------|-------------|
| `Connect.Enabled` | bool | false | Enable Connect framework |
| `Connect.GroupId` | string | "surgewave-connect" | Connect worker group |
| `Connect.ConfigTopic` | string | "surgewave-connect-configs" | Config storage topic |
| `Connect.OffsetsTopic` | string | "surgewave-connect-offsets" | Offsets topic |
| `Connect.StatusTopic` | string | "surgewave-connect-status" | Status topic |

## Control UI

The Control UI reads an `appsettings.json` of its own, next to its executable, or the environment variables of the same names.

| Setting | Default | Description |
|---------|---------|-------------|
| `Broker:ApiUrl` | `http://localhost:9093` | The broker's REST endpoint |
| `Surgewave:Host`, `Surgewave:Port` | the host of `Broker:ApiUrl`, `9092` | Where the broker speaks the native protocol; the plugin pages use it |
| `Kestrel:Endpoints:Http:Url` | `http://*:5050` | Where the UI listens |
| `Auth:Enabled`, `Auth:Providers` | `false`, none | Sign-in through OIDC, SAML or LDAP |
| `Auth:AdminRole` | `surgewave-admin` | The role that may do everything. [The others](../security/rest-api.md#what-a-role-may-change) are for one area each |

With authentication off nobody has a role: the pages show the broker's state, and what needs a role (creating topics,
managing connectors, plugins and roles) is hidden or says so.

## Example Configuration

```json
{
  "Surgewave": {
    "BrokerId": 1,
    "Host": "0.0.0.0",
    "Port": 9092,
    "GrpcPort": 9093,
    "DataDirectory": "/var/surgewave/data",
    "LogDirectory": "/var/surgewave/logs",

    "StorageMode": "File",
    "LogSegmentBytes": 1073741824,
    "LogRetentionHours": 168,

    "AutoCreateTopics": true,
    "DefaultNumPartitions": 3,
    "DefaultReplicationFactor": 1,

    "ProducerBatchSizeBytes": 16384,
    "ProducerLingerMs": 5,

    "UseChannelPipeline": true,
    "ChannelWriteWorkers": 4,

    "Quotas": {
      "Enabled": true,
      "ProducerBytesPerSecond": 10485760
    },

    "SharedMemory": {
      "Enabled": false
    },

    "Connect": {
      "Enabled": false
    }
  }
}
```

## Environment Variable Override

Any setting can be overridden via environment variables:

```bash
export Surgewave__Port=9092
export Surgewave__DataDirectory=/data/surgewave
export Surgewave__Quotas__Enabled=true
```

Use double underscores (`__`) to represent nested settings.

## Kafka Properties

The settings on this page are Surgewave's own, and the broker needs no others. Kafka's names for them are a translation on
top, for a broker that takes over from Kafka and for the clients that ask by those names.

### Take over a server.properties

Translate the file once and keep the result:

```bash
surgewave config from-kafka /etc/kafka/server.properties > appsettings.Production.json
```

The command names what it ignores, because Surgewave has no counterpart, and what it cannot express. In the second
case it exits with 1.

Or let the broker read the file at every start:

```bash
surgewave-broker --Surgewave:Kafka:PropertiesFile=/etc/kafka/server.properties
```

Single properties go to `Surgewave:Kafka:Properties` and win over the file:

```json
{
  "Surgewave": {
    "Kafka": {
      "Properties": { "num.partitions": "3" }
    }
  }
}
```

Without either setting nothing is translated. The order, the later one wins: `appsettings.json` and
`appsettings.<environment>.json`, the Kafka properties, environment variables and command line. The broker logs the
properties it ignores. It does not start with one it cannot express:

| Property | What Surgewave needs |
|---|---|
| `log.dirs` | One directory |
| `log.retention.ms`, `log.retention.minutes` | A whole number of hours, or -1 |
| `listeners` | `PLAINTEXT` listeners that bind an IP address. TLS and SASL are set for the broker, in `Surgewave:Security` |
| `advertised.listeners` | For the first listener, the port it listens on |

The first of the `listeners` becomes `BindAddress`, `Port` and `Host`, the others become `Surgewave:Listeners`. The ones
named in `controller.listener.names` are left out: a Surgewave broker talks to its controllers on `ReplicationPort`. The
addresses in `controller.quorum.voters` have to be those ports.

### Change a setting at runtime

`surgewave broker config alter`, `kafka-configs.sh`, the Control UI, gRPC and REST change some settings while the broker runs. They take a setting by its
own name, without `Surgewave:`, and by Kafka's; both mean the same setting:

```bash
surgewave broker config alter --set DefaultNumPartitions=3
surgewave broker config alter --delete num.partitions

curl -X PUT http://localhost:9093/v3/brokers/0/configs \
  -H "Content-Type: application/json" \
  -d '{"configs": [{"key": "DefaultNumPartitions", "value": "3"}]}'
```

On a broker with SASL the command signs in with `--sasl-username` and `--sasl-password`, and with ACLs the user needs
`AlterConfigs` on the cluster.

An override is kept in `dynamic-config.json` in the data directory and wins over the configuration. Removed, it gives
the configured value back. A list of all settings has Kafka's names, and the settings' own on a broker that runs with
`Surgewave:Kafka:Enabled=false`.

### Which property is which setting

| Kafka property | Setting |
|---|---|
| `broker.id` | `Surgewave:BrokerId` |
| `node.id` | `Surgewave:BrokerId` |
| `broker.rack` | `Surgewave:Rack` |
| `cluster.id` | `Surgewave:ClusterId` |
| `process.roles` | `Surgewave:ProcessRoles` |
| `controller.quorum.voters` | `Surgewave:ControllerQuorumVoters` |
| `socket.send.buffer.bytes` | `Surgewave:SocketSendBufferBytes` |
| `socket.receive.buffer.bytes` | `Surgewave:SocketReceiveBufferBytes` |
| `socket.request.max.bytes` | `Surgewave:MaxRequestSize` |
| `max.connections.per.ip` | `Surgewave:MaxConnectionsPerIp` |
| `message.max.bytes` | `Surgewave:MessageMaxBytes` |
| `log.segment.bytes` | `Surgewave:LogSegmentBytes` |
| `log.retention.hours` | `Surgewave:LogRetentionHours` |
| `log.retention.bytes` | `Surgewave:LogRetentionBytes` |
| `log.message.timestamp.before.max.ms` | `Surgewave:LogMessageTimestampBeforeMaxMs` |
| `log.message.timestamp.after.max.ms` | `Surgewave:LogMessageTimestampAfterMaxMs` |
| `num.partitions` | `Surgewave:DefaultNumPartitions` |
| `default.replication.factor` | `Surgewave:DefaultReplicationFactor` |
| `auto.create.topics.enable` | `Surgewave:AutoCreateTopics` |
| `min.insync.replicas` | `Surgewave:MinInSyncReplicas` |
| `unclean.leader.election.enable` | `Surgewave:UncleanLeaderElectionEnable` |
| `offsets.topic.num.partitions` | `Surgewave:OffsetsTopicNumPartitions` |
| `offsets.topic.replication.factor` | `Surgewave:OffsetsTopicReplicationFactor` |
| `transaction.state.log.num.partitions` | `Surgewave:TransactionStateLogNumPartitions` |
| `transaction.state.log.replication.factor` | `Surgewave:TransactionStateLogReplicationFactor` |
| `share.coordinator.state.topic.num.partitions` | `Surgewave:ShareStateTopicNumPartitions` |
| `share.coordinator.state.topic.replication.factor` | `Surgewave:ShareStateTopicReplicationFactor` |
| `replica.fetch.max.bytes` | `Surgewave:ReplicaFetchMaxBytes` |
| `replica.fetch.wait.max.ms` | `Surgewave:ReplicaFetchWaitMaxMs` |
| `replica.lag.time.max.ms` | `Surgewave:ReplicaLagTimeMaxMs` |
| `replica.lag.max.messages` | `Surgewave:ReplicaLagMaxMessages` |
| `auto.leader.rebalance.enable` | `Surgewave:AllowAutoLeaderRebalance` |
| `leader.imbalance.check.interval.seconds` | `Surgewave:LeaderImbalanceCheckIntervalSeconds` |
| `controlled.shutdown.max.retries` | `Surgewave:ControlledShutdownMaxRetries` |
| `broker.heartbeat.interval.ms` | `Surgewave:HeartbeatIntervalMs` |
| `broker.session.timeout.ms` | `Surgewave:BrokerSessionTimeoutMs` |
| `initial.broker.registration.timeout.ms` | `Surgewave:InitialBrokerRegistrationTimeoutMs` |
| `controller.quorum.request.timeout.ms` | `Surgewave:RaftRequestTimeoutMs` |
| `group.initial.rebalance.delay.ms` | `Surgewave:GroupInitialRebalanceDelayMs` |
| `group.coordinator.background.threads` | `Surgewave:GroupCoordinatorBackgroundThreads` |
| `group.coordinator.cached.buffer.max.bytes` | `Surgewave:GroupCoordinatorCachedBufferMaxBytes` |
| `share.coordinator.cached.buffer.max.bytes` | `Surgewave:ShareCoordinatorCachedBufferMaxBytes` |
| `group.consumer.assignment.interval.ms` | `Surgewave:ConsumerGroupAssignmentIntervalMs` |
| `group.share.assignment.interval.ms` | `Surgewave:ShareGroupAssignmentIntervalMs` |
| `group.share.record.lock.duration.ms` | `Surgewave:ShareRecordLockDurationMs` |
| `group.share.delivery.count.limit` | `Surgewave:ShareDeliveryCountLimit` |
| `group.share.partition.max.record.locks` | `Surgewave:SharePartitionMaxRecordLocks` |
| `group.streams.assignment.interval.ms` | `Surgewave:StreamsGroupAssignmentIntervalMs` |
| `group.streams.session.timeout.ms` | `Surgewave:StreamsGroupSessionTimeoutMs` |
| `group.streams.heartbeat.interval.ms` | `Surgewave:StreamsGroupHeartbeatIntervalMs` |
| `group.streams.num.standby.replicas` | `Surgewave:StreamsGroupNumStandbyReplicas` |
| `transaction.max.timeout.ms` | `Surgewave:Transactions:MaxTimeoutMs` |
| `quota.producer.default` | `Surgewave:Quotas:ProducerBytesPerSecond` |
| `quota.consumer.default` | `Surgewave:Quotas:ConsumerBytesPerSecond` |
| `allow.everyone.if.no.acl.found` | `Surgewave:Security:AllowIfNoAclFound` |
| `log.dirs`, `log.dir` | `Surgewave:DataDirectory` |
| `log.retention.ms`, `log.retention.minutes` | `Surgewave:LogRetentionHours` |
| `super.users` | `Surgewave:Security:SuperUsers` |
| `sasl.enabled.mechanisms` | `Surgewave:Security:SaslMechanisms` |
| `group.streams.rack.aware.assignment.tags` | `Surgewave:StreamsGroupRackAwareAssignmentTags` |

## Next Steps

- [Storage Backends](../storage/index.md) - Storage configuration details
- [Clustering](../clustering/index.md) - Multi-broker setup
- [Security](../security/index.md) - Authentication and authorization
