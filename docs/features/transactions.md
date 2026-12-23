# Transactions

Surgewave supports exactly-once semantics with transactions.

## Overview

Transactions provide:
- **Atomic writes** across partitions
- **Exactly-once** processing
- **Read committed** isolation

## Producer Transactions

### Using the TransactionBuilder

The `SurgewaveNativeClient` provides a fluent transaction API:

```csharp
await using var client = new SurgewaveNativeClient("localhost", 9092);
await client.ConnectAsync();

// Begin a transaction
var tx = client.Transactions.BeginTransaction("my-transactional-id");
await tx.InitAsync();
```

### Transaction Flow

```csharp
var tx = client.Transactions.BeginTransaction("my-transactional-id");
await tx.InitAsync();

try
{
    await tx.SendAsync("orders", partition: 0, key, orderJson);
    await tx.SendAsync("inventory", partition: 0, key, inventoryUpdate);
    await tx.SendBatchAsync("notifications", partition: 0, notifications);

    await tx.CommitAsync();
}
catch
{
    await tx.AbortAsync();
    throw;
}
```

Only what is sent through the transaction (`tx.SendAsync`, `tx.SendBatchAsync`) belongs to it. A message sent with
`client.Messaging` is visible at once and stays when the transaction is aborted. The partition is added to the
transaction with the first message for it. After a commit or an abort the same object is used for the next transaction.

If another producer calls `InitAsync` with the same transactional id, the earlier one is fenced: its next message is
refused with `InvalidProducerEpoch`.

The transaction coordinator of the id, and the leader of the partitions written to, must be the broker the client is
connected to. The native client does not look them up in a cluster; a request to another broker is refused with
`NotCoordinator` or `NotLeader`.

## Consume-Transform-Produce

Exactly-once pattern using the native client:

```csharp
await using var client = new SurgewaveNativeClient("localhost", 9092);
await client.ConnectAsync();

await using var consumer = new SurgewaveConsumer<string, string>(options =>
{
    options.BootstrapServers = "localhost:9092";
    options.GroupId = "processor-group";
    options.IsolationLevel = IsolationLevel.ReadCommitted;
    options.EnableAutoCommit = false;
});

consumer.Subscribe("input-topic");

var tx = client.Transactions.BeginTransaction("processor-producer");
await tx.InitAsync();

while (!cancellationToken.IsCancellationRequested)
{
    var record = await consumer.ConsumeAsync(cancellationToken);
    if (record == null) continue;

    try
    {
        var result = Transform(record.Value);
        await tx.SendAsync("output-topic", record.Partition, key, result);
        await tx.SendOffsetsToTransactionAsync("processor-group", new Dictionary<string, List<(int, long, string?)>>
        {
            [record.Topic] = [(record.Partition, record.Offset + 1, null)],
        });

        await tx.CommitAsync();
    }
    catch
    {
        await tx.AbortAsync();
    }
}
```

## Isolation Levels

### Read Uncommitted (Default)

See all messages including uncommitted:

```csharp
options.IsolationLevel = IsolationLevel.ReadUncommitted;
```

### Read Committed

Only see messages of committed transactions, and messages written outside of transactions:

```csharp
options.IsolationLevel = IsolationLevel.ReadCommitted;
```

A transaction that is still running holds back everything written to the partition after its first message, until it is
committed, aborted or timed out. The low-level client takes the level as an argument of
`client.Messaging.ReceiveAsync(...)`; the `NextOffset` of its result is where to receive from next, which lies behind
messages that were left out.

Push subscriptions (`SurgewaveStreamingConsumer`) read uncommitted messages. The markers that end a transaction are
never delivered, at either level.

A broker that was restarted, or that takes over from a failed leader, knows the open and the aborted transactions of a
partition from its log. The end of a transaction counts for consumers once the in-sync replicas have it.

## Idempotent Producers

A producer with `enable.idempotence` numbers its records. The leader of a partition keeps the numbers of the last five
batches of each producer, and answers one that is sent again with the offset it was written at. It knows them after a
restart and after a change of the leader, and forgets a producer that has written nothing to the partition for a day.
With `acks=all` a repeated batch is acknowledged once the in-sync replicas have it, like the first one.

## Transaction APIs

| API | Description |
|-----|-------------|
| `InitProducerId` | Initialize transactional producer |
| `BeginTransaction` | Start transaction |
| `EndTransaction` | Commit or abort |
| `WriteTxnMarkers` | Cross-broker coordination |
| `AddPartitionsToTxn` | Add partitions to transaction |
| `AddOffsetsToTxn` | Include consumer offsets |

## Configuration

### Transaction Builder

| Setting | Default | Description |
|---------|---------|-------------|
| `transactionalId` | Required | Unique transaction ID (passed to `BeginTransaction()`) |
| `WithTimeout()` | 60000ms | Transaction timeout |

### Broker

```json
{
  "Surgewave": {
    "Transactions": {
      "TimeoutMs": 60000,
      "LogRetentionMs": 604800000,
      "MaxTimeoutMs": 900000
    }
  }
}
```

## Metrics

Prometheus metrics:

| Metric | Description |
|--------|-------------|
| `surgewave_transactions_total` | Total transactions |
| `surgewave_transaction_commits_total` | Committed transactions |
| `surgewave_transaction_aborts_total` | Aborted transactions |
| `surgewave_transaction_duration_ms` | Transaction duration |
| `surgewave_transaction_timeouts_total` | Timed out transactions |

## CLI Commands

```bash
# List transactions
surgewave transactions list

# Describe transaction
surgewave transactions describe <transaction-id>
```

## Error Handling

```csharp
try
{
    var errorCode = await tx.CommitAsync();
    if (errorCode != SurgewaveErrorCode.None)
    {
        Console.WriteLine($"Transaction failed: {errorCode}");
    }
}
catch (InvalidOperationException ex)
{
    // Transaction initialization failed or another producer with same ID is active
    Console.WriteLine($"Transaction error: {ex.Message}");
}
catch (ProtocolException ex)
{
    // Protocol-level error
    await tx.AbortAsync();
}
```

## Best Practices

1. **Use unique transactional.id** - Per producer instance
2. **Keep transactions short** - Avoid long-running transactions
3. **Handle fencing** - Recreate producer on fence exception
4. **Enable read_committed** - For consumers needing isolation

## Next Steps

- [Quotas](quotas.md) - Rate limiting
- [Clustering](../clustering/index.md) - Multi-broker transactions
