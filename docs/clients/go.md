# Go Client

A client that speaks the [native protocol](../transport/native-protocol.md), with nothing but the standard library.
Every call that waits takes a `context.Context`.

The client is young: it has no tagged version yet, and its API may change.

## Install

Go 1.25 or later.

```bash
go get github.com/Kuestenlogik/Surgewave/clients/go@main
```

```go
import surgewave "github.com/Kuestenlogik/Surgewave/clients/go"
```

## Produce

```go
client, err := surgewave.Connect(ctx, "localhost:9092", surgewave.Config{})
if err != nil {
	return err
}
defer client.Close()

producer := surgewave.NewProducer(client, surgewave.ProducerConfig{})
defer producer.Close()

written, err := producer.Send(ctx, surgewave.ProducerRecord{
	Topic:        "orders",
	RecordToSend: surgewave.RecordToSend{Key: []byte("4711"), Value: []byte("new")},
})
```

- `Send` returns once the record is written. With `AcksAll`, the default, that is once every in-sync replica has it;
  with `AcksLeader` once the leader has it.
- `Enqueue` hands a record over and returns a `*Pending`, so that the next record need not wait. `Flush` waits for all.
  A context that ends does not take a record back that has been handed over.
- Records for the same partition keep their order. While a request for a partition is under way, the next records for
  it gather and go together in the one after it.
- The key decides about the partition, with the hash of Kafka's Java client. Records without a key take turns, and
  `Partition: surgewave.ToPartition(2)` names one.

## Consume

```go
consumer, err := surgewave.NewConsumer(client, surgewave.ConsumerConfig{
	Topics: []string{"orders"},
	Group:  "billing",
	Start:  surgewave.Earliest,
})
if err != nil {
	return err
}
defer consumer.Close()

for {
	records, err := consumer.Poll(ctx, 500)
	if err != nil {
		return err
	}
	for _, record := range records {
		fmt.Printf("%s: %s\n", record.Key, record.Value)
	}
}
```

A goroutine per partition reads ahead of the caller. `Poll` may be given a context that ends soon; it loses no records.
Without a `Group` every partition is read; `Assign` and `Seek` name partitions and offsets.

How a group divides the partitions and what is committed when is said in
[Clients for other languages](native-clients.md#consumer-groups).

## Topics and offsets

`Client` has `CreateTopic`, `DeleteTopic`, `Metadata`, `OffsetFor`, `CommitOffset` and `CommittedOffset`, and with
`Produce` and `Fetch` the requests the producer and the consumer are made of.

## TLS

```go
client, err := surgewave.Connect(ctx, "broker:9093", surgewave.Config{TLS: &tls.Config{RootCAs: authorities}})
```

## Errors

A refusal of the broker is a `*BrokerError` with its `Code`:
`errors.Is(err, &surgewave.BrokerError{Code: surgewave.TopicNotFound})`. The others are `ErrConnectionLost`,
`ErrTimeout`, `ErrClosed` and `ErrProtocol`, and the context's own error where the context has ended. What they mean for
a record that was being sent is said in [Clients for other languages](native-clients.md#failures).

The requests of a client to one broker share a connection. A context that ends takes back its own request and leaves the
others alone. A broker that does not take a request within its time, and at least five seconds, loses the connection, and
with it every request on it.

## Next steps

- [Clients for other languages](native-clients.md): what the Python, Go and Rust clients have in common
- [An example program](https://github.com/Kuestenlogik/Surgewave/blob/main/clients/go/examples/pipe/main.go)
