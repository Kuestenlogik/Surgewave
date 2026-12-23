# Clients for Other Languages

There are clients for [Python](python.md), [Go](go.md) and [Rust](rust.md) that speak the
[native protocol](../transport/native-protocol.md). They are in the directory `clients` of the repository and behave
alike; this page says what they have in common. For any other language, use a [Kafka client](kafka-compat.md) or
[gRPC](../transport/grpc.md).

## What they do

| | |
|---|---|
| Producer | Batches per partition, `acks` of all in-sync replicas or the leader, keys, headers, timestamps |
| Consumer | Single partitions, whole topics or a consumer group, read ahead, committed offsets |
| Client | Topics, metadata, offsets by time, and the plain requests for producing and fetching |
| Connections | One per broker with many requests at a time, TLS |

They do not have transactions, SASL, share groups or push streaming. For a broker that asks for
[SASL](../security/sasl.md), use a Kafka client: these are refused with `AuthenticationFailed`.

## Which broker a request goes to

A client is given one broker or several, separated by commas, and finds the others. It sends a request to the broker that
leads the partition or coordinates the group. When a broker answers that it is another one by now, or cannot be
reached, the client asks who it is and tries again, a little slower each time, until the request timeout of 30 seconds is
over.

## Failures

A record is not sent again once a broker may have it. When the connection ends or the time runs out before the answer,
the send fails, and the record **may or may not have been written**. Whoever sends it again may write it twice. When
the broker refused it, it has not been written, except with `NotEnoughReplicasAfterAppend`.

When one record of a batch is refused because it is too large or invalid, the others of the batch are written all the
same.

Everything else, such as fetching or committing, is repeated.

## Consumer groups

The members of a group divide the partitions of their topics evenly, and may be written in different languages: the
clients for Python, Go, Rust and .NET can be members of one group.

Records count as **processed when the next ones are asked for**. What is processed is committed

- every 5 seconds while records are being asked for,
- before partitions go to another member,
- when the consumer is closed.

The records handed out last are not committed by closing the consumer, unless `commit` is called before. So every record is
processed at least once, and after a crash the last ones are processed again. With the commit interval switched off,
only `commit` commits.

Heartbeats are sent in the background. When the group changes, a member joins again with its next poll; if that takes
longer than the rebalance timeout of 60 seconds, the group goes on without it and it joins anew.

A topic that does not exist yet is read once it is made, and new partitions are found within half a minute.

## Values

Keys and values are bytes; what is in them is up to the application. A broker keeps no difference between a value that
is empty and one that is not there: either is a tombstone in a compacted topic and is read as none.

## Test against a broker

`clients/testing/with-brokers.mjs` starts a single broker, a cluster of three and a broker with TLS from a build of the
repository, runs a command and stops them again. The tests of the clients find them in their environment:

```bash
dotnet build -c Release src/Kuestenlogik.Surgewave.Broker.App
node clients/testing/with-brokers.mjs -- pytest clients/python
```

Without the brokers, the tests that need them are skipped.
