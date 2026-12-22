# Kafka Protocol

Surgewave implements ~93% of the Kafka 4.0 wire protocol and tracks Kafka 4.2.

## Compatibility

The authoritative, per-RPC and per-KIP status table — including which RPCs
are wired, which reject with structured errors, and which are intentionally
out of scope — lives under [Conformance](../conformance/index.md) in this docs site
(canonical source: [`CONFORMANCE.md`](https://github.com/Kuestenlogik/Surgewave/blob/main/CONFORMANCE.md)
at the repository root). It is generated from the same
`ApiVersionsResponse.CreateDefault` source and per-handler
`SupportedApiKeys` lists used at runtime.

Quick highlights:

| API Key | API Name | Version Range |
|---------|----------|---------------|
| 0 | Produce | 0-13 |
| 1 | Fetch | 4-18 |
| 2 | ListOffsets | 1-11 |
| 3 | Metadata | 0-13 |
| 8 | OffsetCommit | 2-10 |
| 9 | OffsetFetch | 1-10 |
| 10 | FindCoordinator | 0-6 |
| 11 | JoinGroup | 0-9 |
| 12 | Heartbeat | 0-4 |
| 13 | LeaveGroup | 0-5 |
| 14 | SyncGroup | 0-5 |
| 18 | ApiVersions | 0-5 |
| 19 | CreateTopics | 2-7 |
| 20 | DeleteTopics | 1-6 |
| 68 | ConsumerGroupHeartbeat (KIP-848) | 0-1 |
| 76 | ShareGroupHeartbeat (KIP-932) | 1 |
| 88 | StreamsGroupHeartbeat (KIP-1071) | 0-1 |

For the full matrix and the complete KIP coverage list, see
[Conformance / Kafka API matrix](../conformance/kafka-rpcs.md) and
[Conformance / KIP coverage](../conformance/kips.md).

## Using Kafka Clients

### Confluent.Kafka (.NET)

```csharp
var config = new ProducerConfig
{
    BootstrapServers = "localhost:9092"
};

using var producer = new ProducerBuilder<string, string>(config).Build();
await producer.ProduceAsync("my-topic", new Message<string, string>
{
    Key = "key",
    Value = "value"
});
```

### librdkafka (C/C++)

```c
rd_kafka_conf_t *conf = rd_kafka_conf_new();
rd_kafka_conf_set(conf, "bootstrap.servers", "localhost:9092", NULL, 0);

rd_kafka_t *producer = rd_kafka_new(RD_KAFKA_PRODUCER, conf, NULL, 0);
```

### kafka-python

```python
from kafka import KafkaProducer

producer = KafkaProducer(bootstrap_servers='localhost:9092')
producer.send('my-topic', b'message')
```

### kafka-go

```go
conn, _ := kafka.DialLeader(context.Background(), "tcp", "localhost:9092", "my-topic", 0)
conn.WriteMessages(kafka.Message{Value: []byte("message")})
```

## Protocol Features

### Topic IDs (UUID)

Fetch/Produce v13+ use TopicId instead of topic name:

```
TopicId: 550e8400-e29b-41d4-a716-446655440000
```

### Flexible Versions

Protocol v2+ supports tagged fields:

- Produce v9+
- Fetch v12+
- Metadata v9+

### Compression

| Codec | Type | Support |
|-------|------|---------|
| None | 0 | Yes |
| GZIP | 1 | Yes |
| Snappy | 2 | Yes |
| LZ4 | 3 | Yes |
| ZSTD | 4 | Yes |

### New Consumer Protocol (KIP-848)

OffsetCommit/OffsetFetch v9-10:
- MemberId field
- MemberEpoch field

### Dead Letters of Share Groups

A share group gives a record up when a member rejects it, or when it was delivered as often as the group allows. With a
dead letter topic (KIP-1191) such a record is written there; without one it is archived, and nobody hears of it.

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic dlq.orders --partitions 3
kafka-configs.sh --bootstrap-server localhost:9092 --alter --entity-type topics --entity-name dlq.orders \
  --add-config errors.deadletterqueue.group.enable=true
kafka-configs.sh --bootstrap-server localhost:9092 --alter --entity-type groups --entity-name orders-group \
  --add-config errors.deadletterqueue.topic.name=dlq.orders,errors.deadletterqueue.copy.record.enable=true
```

A letter carries where the record came from and why in its headers: `__dlq.errors.topic`, `__dlq.errors.partition`,
`__dlq.errors.offset`, `__dlq.errors.group`, `__dlq.errors.delivery.count` and `__dlq.errors.message`. The key and value
are the record's when the group has `errors.deadletterqueue.copy.record.enable`, and empty otherwise. The letters of
source partition *n* are in partition *n* modulo the number of partitions of the dead letter topic.

- The topic's name begins with `dlq.`, or what `ShareDeadLetterTopicPrefix` says, and the topic is not compacted.
- A missing topic is created only with `ShareDeadLetterAutoCreateTopics`.
- A letter is written after the acknowledgement is answered. The record is done for the group once the letter is on
  every in-sync replica; a leader that takes over before writes it again, so a letter may be there twice.
- An append that fails is tried five times. After that, or where the topic does not take the letter, the broker logs an
  error with the offsets, and the record is archived without one.
- A record that is larger than the topic's `max.message.bytes` goes without its key and value.

### Failed Requests

A request that fails inside the broker is answered as Kafka answers it: with the API's own response and
`UNKNOWN_SERVER_ERROR`, for the whole request or for each topic, partition, group or resource it named. A timeout
inside the broker is `REQUEST_TIMED_OUT`. The connection stays open; the broker's log says what went wrong.

The connection is closed for a request that cannot be read or is in a version the broker does not advertise, and where
the API has no response for the error (a produce with `acks=0`, a login).

A produce to a topic or partition that does not exist is `UNKNOWN_TOPIC_OR_PARTITION`; it creates neither. Clients
create a topic by asking for its metadata, where `AutoCreateTopics` is on.

## Wire Format

The first 12 bytes of every Kafka frame are fixed; everything from byte 12
onwards is variable-length and version-dependent.

```mermaid
---
title: "Kafka request/response frame (fixed header + variable tail)"
---
packet-beta
0-3: "Length (int32 BE)"
4-5: "API Key (int16 BE)"
6-7: "API Version (int16 BE)"
8-11: "Correlation ID (int32 BE)"
12-23: "Client ID (string: int16 length + UTF-8 bytes)"
24-27: "[Tagged Fields] (flexible versions only)"
28-31: "Payload (API-specific)"
```

Note: only the first 12 bytes are at fixed offsets. `Client ID`,
tagged-fields, and the payload occupy variable byte ranges — the diagram
shows their *order* on the wire, not exact widths.

## Troubleshooting

### Version Mismatch

```
Error: Unsupported API version
```

Check client version compatibility:

```bash
surgewave broker info
```

### Connection Issues

```bash
# Test connectivity
nc -zv localhost 9092

# Check broker logs
surgewave diagnose
```

## Configuration

```json
{
  "Surgewave": {
    "Port": 9092,
    "MaxRequestSize": 104857600,
    "SocketSendBufferBytes": 102400,
    "SocketReceiveBufferBytes": 102400
  }
}
```

## Next Steps

- [Native Protocol](native-protocol.md) - Higher performance
- [Clients](../clients/index.md) - Client library usage
