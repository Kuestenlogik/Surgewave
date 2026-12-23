# Storage Overview

Surgewave provides multiple storage backends optimized for different workloads.

## Available Backends

| Backend | Persistence | Latency | Use Case |
|---------|-------------|---------|----------|
| [Memory](memory.md) | No | Lowest | Testing, caching |
| [FileSystem](filesystem.md) | Yes | Low | General purpose |
| [ZeroCopyWal](filesystem.md#zero-copy-wal) | Yes | Very Low | High performance |
| [Apache Arrow](arrow.md) | Yes | Medium | Analytics, columnar |
| [Parquet](arrow.md) | Yes | Medium | Columnar storage, analytics export |
| [RocksDb](filesystem.md) | Yes | Low | LSM-tree, high write throughput |
| [Lmdb](filesystem.md) | Yes | Low | Memory-mapped B+ tree |
| [DuckDb](arrow.md) | Yes | Medium | Embedded OLAP analytics |
| [Sqlite](filesystem.md) | Yes | Low | Lightweight embedded storage |
| [NvmeDirect](filesystem.md) | Yes | Lowest | Direct NVMe I/O, ultra-low latency |
| [S3](tiered.md) | Yes | High | Cloud object storage |
| [Tiered](tiered.md) | Yes | Variable | Cost optimization (S3/Azure/GCP) |
| [Ephemeral](memory.md#ephemeral-topics) | No (ring-buffer) | Lowest | Real-time distribution |

## Selection Guide

```mermaid
flowchart TB
  Q1{Need persistence?}
  Q1 -->|No| Q2{Real-time pub/sub?}
  Q2 -->|Yes| Eph["Ephemeral (ring-buffer)"]
  Q2 -->|No, general testing| Mem[Memory]
  Q1 -->|Yes| Q3{Primary workload?}
  Q3 -->|Streaming| FS["FileSystem or ZeroCopyWal"]
  Q3 -->|Analytics| Arrow[Apache Arrow]
  Q3 -->|Mixed| ZCW[ZeroCopyWal]
  Q3 --> Q4{Need long-term storage?}
  Q4 -->|Yes| Tier["Tiered (S3/Azure/GCP) + local backend"]
```

## Configuration

Set storage backend in `appsettings.json`:

```json
{
  "Surgewave": {
    "StorageMode": "File"
  }
}
```

Valid values:
- `Memory` - In-memory storage
- `File` - Traditional file-based
- `ZeroCopyWal` - Zero-copy WAL with mmap
- `ZeroCopyMemory` - Zero-copy in-memory with pooling
- `Arrow` - Apache Arrow columnar storage
- `Parquet` - Parquet columnar storage
- `DuckDb` - DuckDB embedded analytics
- `NvmeDirect` - Direct NVMe I/O
- `ObjectStore` - Segments as objects in a directory of the broker's machine

RocksDB, LMDB, SQLite and S3 have no mode of their own. They are packages (`Kuestenlogik.Surgewave.Storage.Engine.*`) for
an embedded broker, which gets their segment factory with `WithStorage`, or for a
[plugin](../features/plugin-development.md) that names a mode for them.

## Performance Comparison

| Message Size | File | ZeroCopyWal | Memory |
|-------------|------|-------------|--------|
| 100 bytes | 286K msg/s | 549K msg/s | 625K msg/s |
| 1 KB | 221K msg/s | 235K msg/s | 450K msg/s |
| 10 KB | 120K msg/s | 145K msg/s | 280K msg/s |

## Storage Architecture

```mermaid
flowchart TB
  Broker[Surgewave Broker]
  Abs["ISurgewaveStorageEngine (abstraction)"]
  subgraph Engines["Storage engines"]
    E1[Memory]
    E2[FileSystem]
    E3[Arrow]
    E4[Parquet]
    E5[RocksDb]
    E6[Lmdb]
    E7[DuckDb]
    E8[Sqlite]
    E9[NvmeDirect]
    E10[S3]
    E11["Tiered (S3/Azure/GCP)"]
  end
  Buf["ISurgewaveBuffer (zero-copy interface)"]
  Mgmt["Segment Management · Index Structures · Compaction"]

  Broker --> Abs --> Engines --> Buf --> Mgmt
```

## After a Restart

Every persistent backend finds its segments again when the broker starts, goes on behind the last record, and deletes
its data with the topic. A segment is named after its first offset. What a backend can lose when the process is killed differs:

| Backend | A segment is | Lost when the process is killed |
|---------|--------------|---------------------------------|
| FileSystem, SQLite, LMDB, RocksDB | A file or directory on the broker | Nothing that was written |
| S3 | Objects under `{prefix}/{directory of the partition}/{offset}/` | The batches not uploaded yet: fewer than `batchFlushCount` (100), unless a flush was asked for |
| ObjectStore | Objects in the store, and a list of them (`chunks`) on the broker | What was in the write buffer: up to `WriteBufferSizeBytes` (64 MB) or `FlushInterval` (30 s) |

S3 and ObjectStore give their buffered batches to the store when the broker stops. An upload that fails is tried again
with the next one, and its batches are readable meanwhile. For records that must not be lost, replicate the topic
([Replication](../clustering/replication.md)); a restarted broker gets what it lacks from the leader. Every broker needs
a prefix, bucket or store of its own then: the names of the objects do not tell brokers apart.

## Common Settings

| Setting | Default | Description |
|---------|---------|-------------|
| `LogSegmentBytes` | 1 GB | Max segment size |
| `LogRetentionHours` | 168 (7 days) | Data retention |
| `LogRetentionBytes` | -1 (unlimited) | Max bytes per topic |

## Next Steps

- [Memory Storage](memory.md) - In-memory configuration
- [FileSystem Storage](filesystem.md) - Persistent storage
- [Apache Arrow](arrow.md) - Columnar storage for analytics
- [Tiered Storage](tiered.md) - Cloud object storage integration
