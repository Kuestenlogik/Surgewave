# Configuration Reference

All configuration keys in alphabetical order by section. Set via `appsettings.json`, environment variables, or CLI arguments.

Environment variable format: replace `:` with `__` (e.g., `Surgewave__Port=9092`).
CLI argument format: `--Surgewave:Port=9092`.

---

## Surgewave (Broker Core)

Section: `Surgewave`

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `BrokerId` | int | `0` | Unique broker ID in a cluster |
| `Host` | string | `localhost` | Name or address clients and the other brokers are told. Also the address the client listener binds, unless `BindAddress` is set |
| `BindAddress` | string | *(unset)* | Address the client listener binds where that is not `Host`: an IP address, `0.0.0.0` or `::`. Needed when `Host` is a DNS name, as in a container or a pod. The MQTT, AMQP, PostgreSQL and QUIC listeners bind the same address unless they have a `BindAddress` of their own |
| `Port` | int | `9092` | Kafka protocol port |
| `Listeners` | list | *(empty)* | Further client listeners, each with `Name`, `Port`, `BindAddress`, `AdvertisedHost`, `AdvertisedHosts`, `AdvertisedPort` and `AdvertisedPortPlusBrokerId`: the address the clients of that listener are told. See [Listeners for clients of different networks](../setup/configuration.md#listeners-for-clients-of-different-networks) |
| `GrpcPort` | int | `9099` | gRPC API port |
| `DataDirectory` | string | `./data` | Log segment storage path |
| `LogDirectory` | string | `./logs` | Application log path |
| `StorageMode` | enum | `File` | `File`, `Memory`, `Arrow`, `ArrowNoCompression`, `ArrowMmap`, `ArrowHighCompression`, `ArrowLowLatency`, `ZeroCopyWal`, `ZeroCopyMemory`, `ObjectStore` |
| `AutoCreateTopics` | bool | `true` | Create a topic a client asks for that is not there. A client that forbids it (`allow.auto.create.topics=false`, an admin client) never creates one |
| `DefaultNumPartitions` | int | `1` | Default partition count for new topics |
| `DefaultReplicationFactor` | short | `1` | Default replication factor |
| `OffsetsTopicNumPartitions` | int | `50` | Partitions of `__consumer_offsets`, whose leaders coordinate groups; fixed once the topic exists |
| `OffsetsTopicReplicationFactor` | short | `3` | Replication factor of `__consumer_offsets`, capped at the configured cluster size |
| `TransactionStateLogNumPartitions` | int | `50` | Partitions of `__transaction_state`, whose leaders coordinate transactional ids; fixed once the topic exists |
| `TransactionStateLogReplicationFactor` | short | `3` | Replication factor of `__transaction_state`, capped at the configured cluster size |
| `ShareStateTopicNumPartitions` | int | `50` | Partitions of `__share_group_state`, whose leaders keep the share partitions' state; fixed once the topic exists |
| `ShareStateTopicReplicationFactor` | short | `3` | Replication factor of `__share_group_state`, capped at the configured cluster size |
| `ShareRecordLockDurationMs` | int | `30000` | How long a share-group member holds a record it fetched before it goes back to the group (`group.share.record.lock.duration.ms`) |
| `ShareDeliveryCountLimit` | int | `5` | How often a share group's record is delivered before it is archived, for a group without its own `share.delivery.count.limit`; 2–10 (`group.share.delivery.count.limit`) |
| `SharePartitionMaxRecordLocks` | int | `2000` | How many records of a share partition may be locked at once, for a group without its own `share.partition.max.record.locks`; 100–10000 (`group.share.partition.max.record.locks`) |
| `ShareRenewAcknowledgeEnable` | bool | `true` | Whether a share-group member may renew a record's lock, for a group without its own `share.renew.acknowledge.enable` |
| `ShareDeadLetterAutoCreateTopics` | bool | `false` | Whether a share group's dead letter topic is created when it does not exist (`errors.deadletterqueue.auto.create.topics.enable`) |
| `ShareDeadLetterTopicPrefix` | string | `dlq.` | What the name of a share group's dead letter topic begins with; empty for any name (`errors.deadletterqueue.topic.name.prefix`) |
| `StreamsGroupSessionTimeoutMs` | int | `45000` | How long a member of a streams group may stay silent before its tasks go to others (`group.streams.session.timeout.ms`) |
| `StreamsGroupHeartbeatIntervalMs` | int | `5000` | How often a member of a streams group sends a heartbeat (`group.streams.heartbeat.interval.ms`) |
| `StreamsGroupNumStandbyReplicas` | int | `0` | How many copies of a stateful task's state other instances of the application keep (`group.streams.num.standby.replicas`) |
| `StreamsGroupRackAwareAssignmentTags` | string[] | `[]` | The client tags the copies are spread over (`group.streams.rack.aware.assignment.tags`) |
| `LogRetentionHours` | int | `168` | Retention period (hours); `-1` keeps records for good |
| `LogRetentionBytes` | long | `-1` | Retention size per partition (-1 = unlimited) |
| `LogMessageTimestampBeforeMaxMs` | long | `9223372036854775807` | How far in the past the timestamp of a record a Kafka client produces may be, for a topic without `message.timestamp.before.max.ms` |
| `LogMessageTimestampAfterMaxMs` | long | `9223372036854775807` | How far in the future it may be, for a topic without `message.timestamp.after.max.ms`. Kafka's default is one hour since 4.0 |
| `LogSegmentBytes` | long | `1073741824` | Max segment size (1 GB), for a topic without `segment.bytes` |
| `MaxConnectionsPerIp` | int | `100` | Max concurrent connections per IP |
| `MaxRequestSize` | int | `104857600` | Max size of one request (100 MB) |
| `MessageMaxBytes` | int | `1048588` | How large a produced message may be, for a topic without `max.message.bytes`: a Kafka client's batch as it is sent, or one record of the other protocols (`message.max.bytes`) |
| `SocketSendBufferBytes` | int | `102400` | Socket send buffer, applied to accepted data-port sockets (new connections) |
| `SocketReceiveBufferBytes` | int | `102400` | Socket receive buffer, applied to accepted data-port sockets (new connections) |
| `EnableDualMode` | bool | `true` | IPv4+IPv6 dual-stack binding |
| `ProducerBatchSizeBytes` | int | `16384` | Default batch size advertised to clients |
| `ProducerLingerMs` | int | `5` | Default linger time advertised to clients |
| `ProducerMaxBatchMessages` | int | `10000` | Max messages per batch |
| `NativeProtocolCompressionEnabled` | bool | `true` | Enable compression on native protocol |
| `NativeProtocolPipelineDepth` | int | `16` | Native protocol request pipeline depth |
| `KafkaPipelineDepth` | int | `8` | Kafka protocol request pipeline depth |
| `MaxStreamingSubscriptionsPerConnection` | int | `100` | Max push subscriptions per native connection |
| `SimdBatchThreshold` | int | `4` | Min batch size for SIMD path (-1=off, 0=always) |
| `UseChannelPipeline` | bool | `true` | Use channel-based write pipeline |
| `ChannelWriteWorkers` | int | `0` | Write workers (0 = auto: 2x CPU, min 8) |
| `ChannelReadWorkers` | int | `8` | Read workers |
| `ChannelWriteBufferSize` | int | `10000` | Channel buffer capacity |
| `ChannelWriteBatchSize` | int | `100` | Messages per channel batch |
| `ChannelWriteBatchDelayMs` | int | `10` | Max wait to fill a channel batch |
| `ShutdownTimeoutSeconds` | int | `30` | Graceful shutdown timeout |
| `ClusterNodes` | string | `""` | The brokers of the cluster, comma-separated, each `id:host:port:replicationPort` |
| `Rack` | string | `null` | Rack identifier for rack-aware replication |
| `ClusterId` | string | `null` | Override cluster ID |
| `AllowAutoLeaderRebalance` | bool | `true` | Automatic preferred leader election |
| `UncleanLeaderElectionEnable` | bool | `false` | A replica that is not in sync may lead where every in-sync replica is gone, for topics that do not set `unclean.leader.election.enable` |
| `LeaderImbalanceCheckIntervalSeconds` | int | `300` | Leader imbalance check interval |
| `ControlledShutdownMaxRetries` | int | `3` | Max retries for controlled shutdown |
| `HeartbeatIntervalMs` | int | `3000` | Heartbeat interval |
| `HeartbeatTimeoutMs` | int | `10000` | Heartbeat timeout |
| `MaxHeartbeatFailures` | int | `3` | Failures before broker marked dead |
| `BrokerSessionTimeoutMs` | int | `20000` | How long the controller goes without a broker's heartbeat before it fences the broker. At least `HeartbeatIntervalMs` plus 10000. |
| `BrokerMinFencedDwellMs` | int | `6000` | Shortest time a fenced broker stays fenced before a heartbeat unfences it. Less than `BrokerSessionTimeoutMs`. |
| `InitialBrokerRegistrationTimeoutMs` | int | `0` | How long a broker that starts may take to catch up with the metadata log and be registered before it exits with code 1. `0` waits for as long as it takes. |
| `ProcessRoles` | string | `broker,controller` | What this node does. Both is combined mode. |
| `ControllerQuorumVoters` | string | *(empty)* | Nodes that vote on metadata, as `id@host:port`. Empty means every broker votes. |
| `RaftDataDirectory` | string | `<DataDirectory>/raft` | Raft log directory; unset, it follows `DataDirectory` |
| `RaftElectionTimeoutMinMs` | int | `150` | Raft election timeout minimum |
| `RaftElectionTimeoutMaxMs` | int | `300` | Raft election timeout maximum |
| `RaftHeartbeatIntervalMs` | int | `50` | Raft leader heartbeat interval |
| `RaftIsolationTimeoutMs` | int | `10000` | How long a controller that reaches no majority stays in office |
| `RaftVoterChangeTimeoutMs` | int | `30000` | How long a change of the voters may take where the request names no time |
| `RaftConnectTimeoutMs` | int | `3000` | How long a node tries to connect to another one of the quorum |
| `RaftRequestTimeoutMs` | int | `5000` | How long one attempt of a request between nodes may take |
| `RaftSnapshotEntries` | int | `10000` | How many applied entries of the metadata log lie between two snapshots of it. `0` takes none and keeps the whole log. |
| `RaftSnapshotRetainedEntries` | int | `1000` | How many of the entries a snapshot covers stay in the metadata log, for nodes that are a little behind. |
| `AutoRebalanceEnabled` | bool | `true` | Automatic partition rebalancing |
| `RebalanceCheckIntervalSeconds` | int | `300` | Rebalance check interval |
| `RebalanceImbalanceThreshold` | double | `0.1` | Imbalance ratio to trigger rebalance |
| `ReassignmentThrottleBytesPerSec` | long | `50000000` | Reassignment throttle (50 MB/s) |
| `ReassignmentMaxConcurrent` | int | `5` | Max concurrent reassignments |
| `GeoReplicationEnabled` | bool | `false` | Enable geo-replication ([cluster linking](../features/cluster-linking.md)) |
| `ClusterLinks` | object[] | `[]` | The links to other clusters; [their options](../features/cluster-linking.md#set-up-a-link) |
| `ActiveReplicationEnabled` | bool | `false` | Enable active-active multi-DC replication |

### Replication

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `ReplicationPort` | int | `9094` | Inter-broker replication port |
| `ReplicationBindAddress` | string | *(unset)* | Address the replication listener binds: an IP address. Unset, every IPv4 interface. `127.0.0.1` for a broker whose peers all run on its own host |
| `MinInSyncReplicas` | int | `1` | Minimum ISR for acks=all |
| `ReplicaLagTimeMaxMs` | int | `30000` | A follower that has not fetched for so long leaves the ISR |
| `ReplicaLagMaxMessages` | long | `10000` | A follower that is further behind for 10 s leaves the ISR |
| `ReplicaFetchMaxBytes` | int | `1048576` | Max bytes per partition and fetch from leader |
| `ReplicaFetchWaitMaxMs` | int | `500` | How long a leader holds a follower's fetch it has nothing for, 10 to 5000. A new record ends the wait |

---

## Surgewave:Gc

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `LatencyMode` | string | `SustainedLowLatency` | GC latency mode: `Interactive`, `LowLatency`, `SustainedLowLatency`, `NoGCRegion` |
| `CompactLargeObjectHeap` | bool | `false` | Compact LOH on full GC |
| `ForceGcAfterMb` | int | `0` | Force GC after N MB allocated (0 = disabled) |

---

## Surgewave:Transactions

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `DefaultTimeoutMs` | int | `60000` | Default transaction timeout (1 minute) |
| `MaxTimeoutMs` | int | `900000` | Maximum transaction timeout (15 minutes) |
| `MinTimeoutMs` | int | `1000` | Minimum transaction timeout |
| `TimeoutCheckIntervalMs` | int | `5000` | How often to check for timed-out transactions |
| `CompletedRetentionHours` | int | `168` | Retention for completed transactions (7 days) |
| `CompactionIntervalHours` | int | `1` | Compaction interval for transaction log |
| `EnablePersistence` | bool | `true` | Persist transaction state to disk |

---

## Surgewave:Quotas

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `Enabled` | bool | `false` | Enable quota enforcement |
| `DefaultProducerBytesPerSec` | long | `0` | Default producer quota (0 = unlimited) |
| `DefaultConsumerBytesPerSec` | long | `0` | Default consumer quota (0 = unlimited) |

---

## Surgewave:BandwidthQuota

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `Enabled` | bool | `false` | Enable bandwidth quota enforcement |
| `DefaultProduceBytesPerSec` | long | `0` | Default produce limit (0 = unlimited) |
| `DefaultConsumeBytesPerSec` | long | `0` | Default consume limit (0 = unlimited) |
| `EnforcementWindowMs` | int | `1000` | Sliding window for rate measurement |
| `ThrottleDelayFactor` | double | `1.5` | Multiplier for throttle delay calculation |

---

## Surgewave:Security

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `WebSocketOrigins` | string[] | `[]` | Web origins, beside the broker's own, whose pages may open a [WebSocket](../transport/websocket.md), of the gRPC API, a plugin or GraphQL |
| `SaslEnabled` | bool | `false` | Enable SASL authentication |
| `SaslMechanisms` | string[] | `["PLAIN"]` | Enabled mechanisms: `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512` |
| `CredentialsFile` | string | `null` | File with users for PLAIN: `username:passwordHash:salt` per line |
| `ScramCredentialsFile` | string | `null` | File the SCRAM users [added while the broker runs](../security/sasl.md#user-management) are kept in; without it they last until the restart |
| `Users` | string[] | `[]` | Users for PLAIN and SCRAM: `"username:password"` |
| `AllowAnonymous` | bool | `false` | With SASL, also serve clients that do not [sign in](../security/sasl.md#anonymous-access) |
| `TlsEnabled` | bool | `false` | Enable TLS |
| `CertificatePath` | string | `null` | Path to PFX/PKCS12 certificate |
| `CertificatePassword` | string | `null` | Certificate password |
| `RequireClientCertificate` | bool | `false` | Require mTLS client certificate |
| `TrustedCaCertificatePath` | string | `null` | CA certificate for client validation |
| `MinTlsVersion` | string | `TLS12` | Least TLS version of a client: `TLS12`, or `TLS13` for that one alone |
| `AclEnabled` | bool | `false` | Enable ACL-based authorization |
| `AclFile` | string | `null` | File the ACLs are kept in; without it they last until the restart |
| `SuperUsers` | string[] | `[]` | Users that bypass ACL checks (format: `User:admin`) |
| `AllowIfNoAclFound` | bool | `false` | Default when no ACL matches (false = deny) |

### Surgewave:Security:OAuth2

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `Enabled` | bool | `false` | Enable OAuth2/OIDC authentication |
| `Issuer` | string | `null` | OIDC issuer URL |
| `JwksUri` | string | `null` | JWKS endpoint (discovered from issuer if null) |
| `Audience` | string | `null` | Expected audience claim |
| `UsernameClaim` | string | `preferred_username` | Claim containing username |
| `GroupsClaim` | string | `groups` | Claim containing roles/groups |
| `ClockSkewMinutes` | int | `5` | Token clock skew tolerance |
| `JwksCacheHours` | int | `1` | JWKS cache duration |
| `RequireHttpsMetadata` | bool | `true` | Require HTTPS for OIDC metadata |
| `AllowedAlgorithms` | string[] | `["RS256","RS384","RS512","ES256","ES384","ES512"]` | Allowed signing algorithms |

---

## Surgewave:SchemaRegistry

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `Enabled` | bool | `true` | Enable the Confluent-compatible Schema Registry |
| `DataPath` | string | `./data/schemas` | Schema storage path |
| `DefaultCompatibility` | string | `Backward` | Default compatibility: `None`, `Backward`, `BackwardTransitive`, `Forward`, `ForwardTransitive`, `Full`, `FullTransitive` |

---

## Surgewave:SchemaEvolution

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `Enabled` | bool | `false` | Enable automatic schema evolution analysis |

---

## Surgewave:SchemaMigration

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `Enabled` | bool | `false` | Enable zero-downtime schema migration |

---

## Surgewave:SchemaLinking

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `Enabled` | bool | `false` | Enable cross-cluster schema synchronization |

---

## Surgewave:TieredStorage

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `Enabled` | bool | `false` | Enable tiered storage |
| `Provider` | string | `local` | Storage provider: `local`, `azure`, `s3`, `gcp` |
| `LocalPath` | string | `./tiered-storage` | Local provider path |
| `AzureConnectionString` | string | `null` | Azure Storage connection string |
| `AzureContainerName` | string | `surgewave-tiered` | Azure Blob container name |
| `S3BucketName` | string | `null` | S3 bucket name |
| `S3Region` | string | `null` | S3 region |
| `GcpBucketName` | string | `null` | GCP bucket name |
| `Prefix` | string | `""` | Object key prefix |
| `LocalRetentionHours` | int | `24` | Hours to keep segments locally after upload |
| `RemoteRetentionHours` | int | `-1` | Hours to retain in remote storage (-1 = forever) |
| `TieringLagHours` | int | `1` | Minimum segment age before tiering |
| `MinSegmentSizeBytes` | long | `1048576` | Minimum segment size to tier (1 MB) |
| `LocalCacheSizeBytes` | long | `1073741824` | Local read cache size (1 GB) |
| `LocalCachePath` | string | `./tiered-cache` | Cache directory for downloaded segments |
| `DeleteAfterUpload` | bool | `true` | Delete local segment after successful upload |
| `TieringIntervalSeconds` | int | `300` | Background tiering check interval |

---

## Surgewave:Connect

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `Enabled` | bool | `false` | Enable Kafka Connect framework |
| `GroupId` | string | `surgewave-connect` | Consumer group for offset management |
| `ConfigTopic` | string | `surgewave-connect-configs` | Connector configuration topic |
| `OffsetsTopic` | string | `surgewave-connect-offsets` | Connector offsets topic |
| `StatusTopic` | string | `surgewave-connect-status` | Connector status topic |
| `OffsetsTopicPartitions` | int | `25` | Partitions of the offsets topic when the worker creates it |
| `StatusTopicPartitions` | int | `5` | Partitions of the status topic when the worker creates it |
| `InternalTopicReplicationFactor` | short | `DefaultReplicationFactor` in a cluster, else `1` | Replication factor of the config, offsets and status topics, the pipeline store and the topics between the nodes of a pipeline when the worker creates them. A standalone worker has `1` |
| `PluginsDirectory` | string | `plugins` | Directory to scan for connector DLLs |
| `SaslUsername` | string | `null` | User the worker signs in to the brokers as. Without one, Connect stays off on a broker with `SaslEnabled` or ACLs. With ACLs it needs one that has the [rights](../security/acl.md#what-is-checked) to these topics and to those of the connectors |
| `SaslPassword` | string | `null` | Its password |
| `SaslMechanism` | string | `PLAIN` | `PLAIN`, `SCRAM-SHA-256` or `SCRAM-SHA-512`, one of those the broker has on |

---

## Surgewave:SharedMemory

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `Enabled` | bool | `false` | Enable shared memory transport for same-host clients |
| `BasePath` | string | `null` | Base path for shared memory files (auto-detected) |
| `RingBufferCapacity` | int | `16777216` | Ring buffer size in bytes (must be power of 2, default 16 MB) |
| `PollingStrategy` | string | `Adaptive` | `BusySpin`, `Sleep`, `Adaptive` |
| `SpinCount` | int | `100` | Spin iterations before yielding |
| `IdleSleepMicroseconds` | int | `1` | Sleep interval when idle (microseconds) |
| `MaxClients` | int | `100` | Max concurrent shared memory clients (0 = unlimited) |
| `ClientScanIntervalMs` | int | `100` | Interval to scan for new client connections |

---

## Surgewave:Audit

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `Enabled` | bool | `false` | Enable audit logging |
| `Partitions` | int | `1` | Audit log topic partition count |
| `ReplicationFactor` | short | `1` | Audit log topic replication factor |
| `RetentionMs` | long | `604800000` | Audit log retention (7 days) |
| `ExcludeInternalTopics` | bool | `true` | Exclude `__` topics from audit |
| `LogSuccessfulAuthentication` | bool | `false` | Log successful logins |
| `LogAuthorizationChecks` | bool | `false` | Log all ACL checks (verbose) |

---

## Surgewave:Ttl

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `Enabled` | bool | `false` | Enable per-message TTL via `surgewave-ttl-ms` header |
| `DefaultTtlMs` | long | `0` | Default TTL (0 = no default, messages live forever) |
| `MaxTtlMs` | long | `604800000` | Maximum allowed TTL (7 days) |
| `IndexCleanupIntervalMs` | int | `1000` | TTL index sweep interval |

---

## Surgewave:Deduplication

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `Enabled` | bool | `false` | Enable content-based deduplication (XxHash64) |
| `MaxEntriesPerPartition` | int | `10000` | Max hash entries per partition |
| `WindowSizeMs` | long | `300000` | Deduplication window size (5 minutes) |
| `CleanupIntervalMs` | int | `10000` | Cleanup interval for expired entries |

---

## Surgewave:DelayDelivery

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `Enabled` | bool | `false` | Enable delayed delivery via `surgewave-deliver-at-ms` / `surgewave-deliver-after-ms` headers |
| `MaxDelayMs` | long | `604800000` | Maximum allowed delay (7 days) |
| `IndexCleanupIntervalMs` | int | `1000` | Delay index sweep interval |

---

## Surgewave:BrokerDlq

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `Enabled` | bool | `false` | Enable broker-level DLQ management |
| `MaxRetries` | int | `3` | Max retry attempts before DLQ routing |
| `RetryBackoffMs` | long | `1000` | Delay between retries |
| `TopicSuffix` | string | `.DLQ` | Suffix appended to source topic to form DLQ topic name |
| `CleanupIntervalMs` | int | `60000` | Retry tracking cleanup interval |
| `EntryMaxAgeMs` | long | `300000` | Max age for retry tracking entries (5 minutes) |

---

## Surgewave:Mqtt

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `Enabled` | bool | `false` | Enable MQTT protocol adapter |
| `Port` | int | `1883` | MQTT TCP port |
| `BindAddress` | string | *(unset)* | Address to listen on; unset, the one of the client listener. `Amqp`, `PostgreSql` and `Quic` have the same key |
| `TopicPrefix` | string | `mqtt.` | Prefix for Surgewave topic names (MQTT `/` becomes `.`) |
| `MaxClients` | int | `1000` | Max concurrent MQTT connections |
| `MaxMessageSizeBytes` | int | `262144` | Max payload size (256 KB) |
| `AllowAnonymous` | bool | `true` | Allow unauthenticated MQTT connections |
| `KeepAliveSeconds` | int | `60` | MQTT keep-alive interval |

---

## Surgewave:WebSocket

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `Enabled` | bool | `false` | Enable WebSocket protocol adapter |
| `Path` | string | `/ws` | Base URL path for WebSocket endpoints |
| `MaxMessageSizeBytes` | int | `1048576` | Max WebSocket message size (1 MB) |
| `PingInterval` | TimeSpan | `00:00:30` | WebSocket ping interval |
| `MaxConnections` | int | `5000` | Max concurrent WebSocket connections |

---

## Surgewave:GraphQL

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `Enabled` | bool | `false` | Enable GraphQL API |
| `Path` | string | `/graphql` | HTTP path for GraphQL endpoint |

---

## Surgewave:Mcp

The [MCP server](../ai/mcp-server.md) of the broker.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `Enabled` | bool | `false` | Enable the MCP server |
| `Path` | string | `/mcp` | HTTP path of the MCP server |
| `AllowedOrigins` | string[] | `[]` | Web origins whose pages may call it; a browser's request for any other page is refused |

---

## Surgewave:ML

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `Enabled` | bool | `false` | Enable ONNX ML scoring subsystem |
| `ModelsDirectory` | string | `models` | Directory to scan for `.onnx` model files |
| `MaxModelsLoaded` | int | `10` | Max simultaneous loaded models |
| `UseGpu` | bool | `false` | Use CUDA GPU acceleration |

---

## Surgewave:Wasm

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `Enabled` | bool | `false` | Enable WASM plugin subsystem |
| `WasmDirectory` | string | `wasm-plugins` | Directory for WASM plugin subdirectories |
| `MaxMemoryBytes` | long | `67108864` | Max linear memory per WASM module (64 MB) |
| `ExecutionTimeout` | TimeSpan | `00:00:30` | Max duration for a single WASM function call |
| `AllowFileAccess` | bool | `false` | Allow WASM file system access via WASI |
| `AllowNetworkAccess` | bool | `false` | Allow WASM outbound network via WASI |
| `EnableHotDeploy` | bool | `true` | Auto-reload on `.wasm` file changes |
| `HotDeployDebounce` | TimeSpan | `00:00:02` | Debounce interval for hot-deploy events |

---

## Surgewave:DataMesh

Of the plugin for [Data Mesh](../features/data-mesh.md); without it these settings do nothing.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `Enabled` | bool | `false` | Enable Data Mesh subsystem |
| `QualityCheckIntervalSeconds` | int | `300` | Quality measurement interval |
| `QualitySampleSize` | int | `100` | Messages to sample for quality measurement |
| `InternalTopicName` | string | `__data_mesh_products` | Compacted internal topic for product state |

---

## Surgewave:Privacy

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `Enabled` | bool | `false` | Enable privacy-by-design subsystem |
| `AuditLoggingEnabled` | bool | `true` | Enable privacy audit events |
| `AuditTopic` | string | `__privacy_audit` | Internal audit events topic |
| `DefaultPiiScanEnabled` | bool | `false` | Scan all topics for PII by default |

---

## Surgewave:Tenancy

Of the plugin for multi-tenancy; without it these settings do nothing.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `Enabled` | bool | `false` | Enable multi-tenancy subsystem |
| `TopicSeparator` | string | `/` | Separator for `tenant/namespace/topic` naming |
| `RequireNamespace` | bool | `false` | Require namespaced topic names for all topics |
| `InternalTopicName` | string | `__tenants` | Compacted internal topic for tenant state |

---

## Surgewave:SharedState (Surgewave Control)

Settings of the Control UI, not of a broker. See [Several instances of Control](../operations/control.md).

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `BootstrapServers` | string | - | Client port of the brokers, `host:port` separated by commas. Unset, each instance keeps its state in files |
| `Key` | string | - | Secret of at least 32 characters, the same for all instances; encrypts the topic. Required with `BootstrapServers` |
| `Topic` | string | `__surgewave_control` | Compacted topic with one partition, created if it is missing |
| `ReplicationFactor` | short | `1` | Replicas of the topic when it is created |
| `SaslUsername` | string | `null` | User Control signs in to these brokers as |
| `SaslPassword` | string | `null` | Its password |
| `SaslMechanism` | string | `PLAIN` | `PLAIN`, `SCRAM-SHA-256` or `SCRAM-SHA-512`, one of those the broker has on |

---

## Surgewave:AutoTuning

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `Enabled` | bool | `false` | Enable auto-tuning recommendations |
| `Mode` | enum | `SuggestOnly` | `SuggestOnly` (recommend only) or `AutoApply` (apply automatically) |
| `AnalysisIntervalSeconds` | int | `30` | Analysis run interval |
| `DisabledRules` | string[] | `[]` | Rule IDs to exclude from analysis |

---

## Surgewave:CruiseControl

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `Enabled` | bool | `false` | Enable Cruise Control auto-balancing |

---

## Surgewave:CrossTopicTransactions

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `Enabled` | bool | `true` | Enable cross-topic REST transaction API |
