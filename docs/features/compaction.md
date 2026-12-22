# Log Compaction

Keep only the latest value per key.

## Overview

Log compaction:
- Retains latest record per key
- Removes older duplicate keys
- Preserves ordering within key

## Use Cases

- **Database changelog** - Table snapshots
- **Configuration** - Latest config per key
- **State management** - Event sourcing

## Configuration

### Per-Topic

```bash
surgewave topics create my-topic --config cleanup.policy=compact
```

Or via alter:

```bash
surgewave topics alter-config my-topic --set cleanup.policy=compact
```

### Broker Defaults

```json
{
  "Surgewave": {
    "LogCleanerEnabled": true,
    "LogCleanerMinCleanableRatio": 0.5,
    "LogCleanerDeleteRetentionMs": 86400000
  }
}
```

## How It Works

Compaction keeps only the latest record for each key. Records `A:1`, `A:2`
become obsolete once `A:3` is written; same for the `B` and `C` keys:

```mermaid
flowchart TB
  subgraph Before["Before compaction (8 records)"]
    direction LR
    A1["A:1"] --> B1["B:1"] --> A2["A:2"] --> C1["C:1"] --> B2["B:2"] --> A3a["A:3"] --> C2a["C:2"] --> B3a["B:3"]
  end
  subgraph After["After compaction (3 records, latest per key)"]
    direction LR
    A3b["A:3"] --> C2b["C:2"] --> B3b["B:3"]
  end
  Before -. compact .-> After
```

The active segment is never compacted: a partition needs a closed one first. What stays, stays as it was written:

- A record keeps its offset, its timestamp, its headers and its batch's codec. The offsets of removed records are gaps;
  a consumer that asks for one reads on from the next record there is.
- A record without a key is never removed.
- Of the records of a transaction, only committed ones supersede an older value. Those of an aborted transaction are
  removed; those of one that is still open supersede nothing yet. Transaction markers stay.
- A batch whose records cannot be read is left alone, and so is every tombstone after it.
- The log start offset does not move, also after a restart.

Compaction runs while the partition is read and written. A read that is under way when a segment is replaced starts over
in the new one. On Windows a segment that a reader has mapped cannot be replaced; the next run tries again.

## Settings

| Setting | Default | Description |
|---------|---------|-------------|
| `cleanup.policy` | delete | delete, compact, delete,compact, ephemeral |
| `ephemeral.buffer.bytes` | 67108864 | Ring buffer size for ephemeral topics (64MB) |
| `min.cleanable.dirty.ratio` | 0.5 | Min dirty ratio to trigger |
| `delete.retention.ms` | 86400000 | Tombstone retention (24h) |
| `min.compaction.lag.ms` | 0 | Min age before compaction |
| `max.compaction.lag.ms` | ∞ | Max age before forced compaction |

## Tombstones

Delete a key by producing null value:

```csharp
await producer.ProduceAsync("topic", "key-to-delete", null);
```

Tombstones retained for `delete.retention.ms` then removed.

## Cleanup Policies

### Delete Only (Default)

Remove old segments based on retention:

```bash
surgewave topics create logs --config cleanup.policy=delete
```

### Compact Only

Keep latest per key, no time-based deletion:

```bash
surgewave topics create config --config cleanup.policy=compact
```

### Compact + Delete

Compact and also delete old data:

```bash
surgewave topics create events --config cleanup.policy=compact,delete
```

### Ephemeral (Ring-Buffer)

No persistence - messages stored in a fixed-size ring buffer that wraps around:

```bash
surgewave topics create sensor-data --config cleanup.policy=ephemeral --config ephemeral.buffer.bytes=67108864
```

Ephemeral topics use `EphemeralPartitionLog` instead of `PartitionLog`. Messages are only available within the ring-buffer window. When the buffer is full, the oldest messages are evicted and `LogStartOffset` advances.

| Feature | Delete/Compact | Ephemeral |
|---------|---------------|-----------|
| Persistence | Yes | No (ring-buffer only) |
| Survives restart | Yes | No |
| Consumer replay | Full history | Buffer window only |
| Retention/Compaction workers | Active | Skipped |
| Use case | Logs, state stores | Live dashboards, telemetry, cache invalidation |

Configuration:

| Setting | Default | Description |
|---------|---------|-------------|
| `ephemeral.buffer.bytes` | 64 MB | Ring buffer size (supports KB, MB, GB units) |

See also: [Memory Storage](../storage/memory.md#ephemeral-topics) for comparison with memory storage mode.

## Segment Management

Compaction works on closed segments:

```mermaid
flowchart TB
  Active["Active segment (not compacted)"]
  Closed2["Closed segment 2 (eligible for compaction)"]
  Closed1["Closed segment 1 (already compacted)"]
  Active --> Closed2 --> Closed1
```

## Dirty Ratio

Compaction triggered when:

```
dirty_bytes / total_bytes >= min.cleanable.dirty.ratio
```

Lower ratio = more frequent compaction = fresher data

## Best Practices

1. **Use meaningful keys** - Keys determine deduplication
2. **Set appropriate retention** - For tombstones
3. **Monitor log size** - Compaction reduces size
4. **Consider min lag** - Avoid compacting recent data

## Monitoring

| Metric | Description |
|--------|-------------|
| `surgewave_compaction_rate` | Records compacted/sec |
| `surgewave_compaction_lag` | Oldest uncompacted offset |
| `surgewave_dirty_ratio` | Current dirty ratio |

## Next Steps

- [Storage](../storage/index.md) - Storage backends
- [Clustering](../clustering/index.md) - Replication
