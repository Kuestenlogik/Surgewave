# Cluster Linking

A cluster link mirrors topics of another cluster into this one: the same records at the same offsets, with the
configuration and the consumer groups of the original. The remote cluster is a Surgewave or an Apache Kafka cluster, and
nothing is installed there: the link reads from it as a consumer does.

A mirror topic is read-only until it is promoted. Then producers and consumers move over, and the consumers go on at the
offsets they had.

```mermaid
flowchart LR
    subgraph Source["Remote cluster"]
        SO["orders"]
        SG["group billing<br/>offset 4711"]
    end
    subgraph Target["This cluster"]
        TO["orders<br/>(read-only mirror)"]
        TG["group billing<br/>offset 4711"]
    end

    SO -->|"fetch, leader to leader"| TO
    SG -->|"offset sync"| TG
```

## Set up a link

Links are off until `Surgewave:GeoReplicationEnabled` is `true` on every broker. A link is configured there, or made
while the cluster runs.

```json
{
  "Surgewave": {
    "GeoReplicationEnabled": true,
    "ClusterLinks": [
      {
        "LinkId": "west",
        "RemoteBootstrapServers": "west-1:9092,west-2:9092",
        "TopicFilter": "^(orders|payments)$",
        "SecurityProtocol": "SASL_SSL",
        "SaslMechanism": "SCRAM-SHA-512",
        "SaslUsername": "link",
        "SaslPassword": "..."
      }
    ]
  }
}
```

```bash
surgewave link create --link-id west --remote west-1:9092 --topic-filter '^(orders|payments)$'
surgewave link describe --link-id west
```

A link made at one broker runs on all of them, and is there again after a restart. It cannot carry a password: the
cluster keeps such links in its metadata, where it would be readable. A link that signs in is configured at the brokers,
the same on each, and is taken away there too; the REST interface refuses to delete it.

| Option | Default | Description |
|--------|---------|-------------|
| `LinkId` | | Name of the link |
| `RemoteBootstrapServers` | | Any brokers of the remote cluster; the link finds the others from them |
| `RemoteClusterId` | | The cluster id, for display; the one the remote cluster names where it is not set |
| `TopicFilter` | `.*` | Regular expression of the topics to mirror |
| `TopicExcludes` | `[]` | Names of topics not to mirror |
| `TopicPrefix` | | What the mirrors' names begin with, before the name of the original |
| `SyncTopicConfigs` | `true` | Take over the configuration of the topics |
| `SyncConsumerOffsets` | `true` | Take over the committed offsets of the consumer groups |
| `ConsumerGroupFilter` | `.*` | Regular expression of those groups |
| `SyncAcls` | `false` | Take over the ACLs |
| `MetadataSyncIntervalMs` | `30000` | How often new topics, partitions, configurations and ACLs are looked for |
| `ConsumerOffsetSyncIntervalMs` | `10000` | How often offsets are taken over |
| `FetchIntervalMs` | `500` | How long a fetch waits at the remote cluster for new records. They are sent when they are there |
| `FetchMaxBytes` | `1048576` | The most one fetch brings |
| `FetcherThreads` | `4` | Connections to each remote broker that partitions are fetched over |
| `SecurityProtocol` | `PLAINTEXT` | `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT` or `SASL_SSL` |
| `SaslMechanism` | `PLAIN` | `PLAIN`, `SCRAM-SHA-256` or `SCRAM-SHA-512` |
| `SaslUsername`, `SaslPassword` | | What the link signs in with. Configuration only |
| `SslCaLocation` | the machine's | PEM file with the authorities to trust |
| `SslCertificateLocation`, `SslKeyLocation`, `SslKeyPassword` | | Client certificate in PEM. Configuration only |

In the remote cluster the link needs what a consumer needs, and what it is asked to sync: `Read` and
`DescribeConfigs` on the topics, `Describe` on the groups, `Describe` on the cluster for the groups and the ACLs.

## What is mirrored

- **Records** byte for byte, at the offsets they have in the remote cluster, with their checksums compared. There is
  nothing to translate. Offsets that compaction or an aborted transaction left empty there are empty here.
- **Topics** that match and that this cluster does not have. A topic of the same name that is already here is left
  alone. New partitions follow. Topics of the brokers themselves (`__…`, `_surgewave…`) are passed over, and so are the
  mirrors of the remote cluster.
- **Configuration**, except what concerns only the cluster it is set in, such as throttles.
- **Consumer group offsets**, for groups that have no members here. A group that consumes here keeps its own, and an
  offset is taken over only once the mirror has the records before it.
- **ACLs**, where `SyncAcls` is on. One that the link brought and that is gone there is removed here. That is known
  since the broker started: one removed in between stays.

Each broker fetches the partitions it leads from the brokers that lead them there. When a leader moves, on either side,
the link follows. When the remote cluster does not answer, the link goes on trying and says so in its state.

If the retention of the remote cluster overtakes the mirror, the mirror goes on where the remote's log begins, and the
broker logs which offsets it missed. If the remote log ends before the mirror does, because the topic was made anew or
its log was cut, the partition stops, and `problem` in its status says why.

## Read-only

A mirror refuses records over every protocol: `INVALID_REQUEST` over Kafka, `InvalidRequest` over the native protocol,
status 409 over REST. Partitions cannot be added to it. Its configuration can be changed, and what the remote cluster
sets is set again with the next sync.

The entries `surgewave.mirror.link` and `surgewave.mirror.source` of the topic's configuration say what it is a mirror
of. They are read-only.

## Move over

**Planned.** Stop the producers in the remote cluster, then promote:

```bash
surgewave mirror promote orders --link west --wait 60
```

The broker waits until the mirror has every record, takes the group offsets over once more, and makes the topic
writable. If records are still missing when the time is up, it says how many, and the topic stays a mirror. The offsets
of groups that another broker coordinates are those of its last interval, so consumers of such a group may read a few
records again.

**The remote cluster is lost.**

```bash
surgewave mirror failover orders --link west
```

The topic is writable at once, with the records that arrived.

A topic that was promoted is an ordinary topic, and the link does not mirror it again. A mirror that is deleted while
the link runs is made anew: exclude the topic first.

**Back again.** Delete the topic in the remote cluster, link in the other direction, and promote there.

## Clusters that mirror each other

With a prefix, two clusters can each write their own `orders` and read the other's:

```bash
surgewave link create --link-id west --remote west-1:9092 --topic-prefix west.   # in the east
surgewave link create --link-id east --remote east-1:9092 --topic-prefix east.   # in the west
```

A consumer that wants both reads `orders` and `west.orders`. A topic has one writing cluster, so there are no conflicts
to resolve.

## REST API

At `/api/cluster-links`, on the port of the REST interface (9093 unless set).

| Method | Endpoint | Description |
|--------|----------|-------------|
| `GET` | `/` | All links with their state and lag |
| `POST` | `/` | Make a link. One whose remote cluster does not answer is made, in the state `Error` |
| `GET` | `/{linkId}` | One link |
| `DELETE` | `/{linkId}` | Remove a link that was made at runtime. Its mirrors stay, read-only until they are failed over |
| `POST` | `/{linkId}/pause`, `/{linkId}/resume` | Stop and go on fetching. Nothing written after the pause is stored before the link goes on. A pause outlasts a restart |
| `GET` | `/{linkId}/mirror-topics` | The mirrors with the end, the source's end, the lag and the problem of each partition |
| `POST` | `/{linkId}/mirror-topics/{topic}/promote?timeoutSeconds=30` | Promote; 409 with the number of records missing |
| `POST` | `/{linkId}/mirror-topics/{topic}/failover` | Make it writable at once |

```bash
curl -X POST http://localhost:9093/api/cluster-links \
  -H "Content-Type: application/json" \
  -d '{"linkId": "west", "remoteBootstrapServers": "west-1:9092", "topicFilter": "^orders$"}'
```

`POST /` takes `linkId`, `remoteBootstrapServers`, `remoteClusterId`, `topicFilter`, `topicExcludes`, `topicPrefix`,
`syncTopicConfigs`, `syncConsumerOffsets`, `consumerGroupFilter`, `syncAcls`, `securityProtocol` and `sslCaLocation`.

With authentication off, links can be made and removed from the machine of the broker only.

## Compared with Confluent Cluster Linking

| | Surgewave | Confluent |
|---|---|---|
| Records at the same offsets, read-only mirrors | yes | yes |
| Remote cluster is Apache Kafka | yes | yes |
| Topics by filter, configuration, group offsets, ACLs | yes | yes |
| Prefix for mirrors that go both ways | yes | yes |
| Promote with the lag checked, failover | yes | yes |
| Pause | the whole link | the link, or one mirror |
| Mirror of a mirror | no | yes |
| Links opened by the source cluster | no | yes |
| Going back by reversing the link | no, by a new link | yes |
| Credentials of a link | broker configuration | broker configuration or the link's own |

A consumer with `isolation.level=read_committed` on a mirror waits for open transactions as on the original, but may see
records of aborted ones: the index of aborted transactions is not mirrored.

## Next Steps

- [Schema Linking](schema-linking.md) - Cross-cluster schema synchronization
- [Transactions](transactions.md) - Exactly-once semantics
