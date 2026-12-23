using System.Buffers.Binary;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Storage.Engine;
using LightningDB;

namespace Kuestenlogik.Surgewave.Storage.Engine.Lmdb;

/// <summary>
/// LMDB-based storage engine with memory-mapped B+Tree.
/// Extremely fast reads via memory-mapping, ACID transactions, zero-copy reads.
/// Ideal for read-heavy workloads with moderate write rates.
/// </summary>
public sealed class LmdbStorageEngine : ISurgewaveStorageEngine
{
    private readonly LightningEnvironment _env;
    private readonly LightningDatabase _dataDb;
    private readonly LightningDatabase _metaDb;
    private readonly LightningDatabase _tsDb;
    private readonly string _dbPath;
    private readonly long _baseOffset;
    private readonly long _maxSize;
    private readonly ISurgewaveBufferPool _bufferPool;

    // Not "data", "meta" and "timestamp": those of earlier versions are in another order.
    private const string DataDbName = "batches";
    private const string MetaDbName = "state";
    private const string TimestampDbName = "timestamps";

    private long _currentOffset;
    private long _size;
    private long _maxTimestamp;
    private long? _firstOffset;
    private bool _disposed;

    private readonly object _writeLock = new();

    /// <inheritdoc/>
    public long BaseOffset => _baseOffset;

    /// <inheritdoc/>
    public long CurrentOffset => Volatile.Read(ref _currentOffset);

    /// <inheritdoc/>
    public long Size => Volatile.Read(ref _size);

    /// <inheritdoc/>
    public bool IsFull => Size >= _maxSize;

    /// <inheritdoc/>
    public DateTime CreatedAt { get; }

    /// <inheritdoc/>
    public long MaxTimestamp => Volatile.Read(ref _maxTimestamp);

    /// <inheritdoc/>
    public long? FirstOffset => _firstOffset;

    /// <summary>Opens the segment kept in the LMDB environment at the given path, or creates it.</summary>
    public LmdbStorageEngine(
        string dbPath,
        long baseOffset,
        long maxSize,
        bool createNew,
        ISurgewaveBufferPool? bufferPool = null)
    {
        _dbPath = dbPath;
        _baseOffset = baseOffset;
        _currentOffset = baseOffset;
        _maxSize = maxSize;
        _bufferPool = bufferPool ?? DefaultSurgewaveBufferPool.Shared;
        CreatedAt = DateTime.UtcNow;

        Directory.CreateDirectory(dbPath);

        // Configure LMDB environment
        _env = new LightningEnvironment(dbPath)
        {
            MaxDatabases = 3,
            // Pages that are half full, and room for the engine itself, which a small segment does not leave.
            MapSize = maxSize * 2 + 16 * 1024 * 1024
        };
        _env.Open(EnvironmentOpenFlags.WriteMap | EnvironmentOpenFlags.MapAsync);

        // Create databases. Opened once: LMDB does not take that from two transactions at a time.
        using (var txn = _env.BeginTransaction())
        {
            _dataDb = txn.OpenDatabase(DataDbName, new DatabaseConfiguration { Flags = DatabaseOpenFlags.Create });
            _metaDb = txn.OpenDatabase(MetaDbName, new DatabaseConfiguration { Flags = DatabaseOpenFlags.Create });
            _tsDb = txn.OpenDatabase(TimestampDbName, new DatabaseConfiguration { Flags = DatabaseOpenFlags.Create });
            txn.Commit();
        }

        if (!createNew)
        {
            LoadMetadata();
        }
    }

    /// <inheritdoc/>
    public ValueTask<(long baseOffset, int recordCount)> AppendAsync(
        ReadOnlySpan<byte> recordBatch,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        var (batchBaseOffset, recordCount, maxTimestamp) = ParseBatchHeader(recordBatch);

        lock (_writeLock)
        {
            using var txn = _env.BeginTransaction();

            // Write batch data (key = offset as big-endian for proper ordering)
            var keyBuffer = new byte[8];
            BinaryPrimitives.WriteInt64BigEndian(keyBuffer, batchBaseOffset);
            txn.Put(_dataDb, keyBuffer, recordBatch.ToArray());

            // Update timestamp index
            if (maxTimestamp > 0)
            {
                var tsKey = new byte[8];
                BinaryPrimitives.WriteInt64BigEndian(tsKey, maxTimestamp);
                txn.Put(_tsDb, tsKey, keyBuffer, PutOptions.NoOverwrite);
            }

            // With the batch: a broker that does not stop in order finds both or neither.
            var end = batchBaseOffset + RecordBatchSpan.OffsetsOf(recordBatch);
            var maxSeen = Math.Max(_maxTimestamp, maxTimestamp);
            SaveMetadata(txn, end, _size + recordBatch.Length, maxSeen, _firstOffset ?? batchBaseOffset);
            txn.Commit();

            _firstOffset ??= batchBaseOffset;
            Volatile.Write(ref _maxTimestamp, maxSeen);
            Volatile.Write(ref _currentOffset, end);
            Volatile.Write(ref _size, _size + recordBatch.Length);
        }

        return ValueTask.FromResult((batchBaseOffset, recordCount));
    }

    /// <inheritdoc/>
    public ValueTask<(long baseOffset, int recordCount)> AppendAsync(
        ISurgewaveBuffer recordBatch,
        CancellationToken cancellationToken = default)
    {
        return AppendAsync(recordBatch.Span, cancellationToken);
    }

    /// <inheritdoc/>
    public ValueTask<IStorageReadLease> ReadAsync(
        long startOffset,
        int maxBytes,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        if (startOffset < _baseOffset || startOffset >= CurrentOffset)
        {
            return ValueTask.FromResult<IStorageReadLease>(EmptyStorageReadLease.Instance);
        }

        using var txn = _env.BeginTransaction(TransactionBeginFlags.ReadOnly);

        // Find starting position
        var batchOffset = FindBatchOffsetForRead(txn, startOffset);
        if (batchOffset == null)
        {
            return ValueTask.FromResult<IStorageReadLease>(EmptyStorageReadLease.Instance);
        }

        var batchOffsets = new List<int>();
        var batches = new List<byte[]>();
        var totalBytes = 0;

        using var cursor = txn.CreateCursor(_dataDb);
        var keyBuffer = new byte[8];
        BinaryPrimitives.WriteInt64BigEndian(keyBuffer, batchOffset.Value);

        var resultCode = cursor.SetRange(keyBuffer);
        while (resultCode == MDBResultCode.Success)
        {
            var current = cursor.GetCurrent();
            var data = current.value.CopyToNewArray();

            if (totalBytes > 0 && totalBytes + data.Length > maxBytes)
                break;

            batchOffsets.Add(totalBytes);
            batches.Add(data);
            totalBytes += data.Length;

            resultCode = cursor.Next().resultCode;
        }

        if (totalBytes == 0)
        {
            return ValueTask.FromResult<IStorageReadLease>(EmptyStorageReadLease.Instance);
        }

        var combined = new byte[totalBytes];
        var position = 0;
        foreach (var batch in batches)
        {
            batch.CopyTo(combined, position);
            position += batch.Length;
        }

        var buffer = _bufferPool.Wrap(combined);
#pragma warning disable CA2000
        var lease = new StorageReadLease(buffer, batchOffsets);
#pragma warning restore CA2000

        return ValueTask.FromResult<IStorageReadLease>(lease);
    }

    /// <inheritdoc/>
    public ValueTask FlushAsync(CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        lock (_writeLock)
        {
            _env.Flush(true);
        }

        return ValueTask.CompletedTask;
    }

    /// <inheritdoc/>
    public long? FindOffsetByTimestamp(long targetTimestamp)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        using var txn = _env.BeginTransaction(TransactionBeginFlags.ReadOnly);
        using var cursor = txn.CreateCursor(_tsDb);

        var tsKey = new byte[8];
        BinaryPrimitives.WriteInt64BigEndian(tsKey, targetTimestamp);

        // The first batch, not the lowest timestamp: producers' clocks differ.
        long? first = null;
        for (var resultCode = cursor.SetRange(tsKey); resultCode == MDBResultCode.Success; resultCode = cursor.Next().resultCode)
        {
            var offset = BinaryPrimitives.ReadInt64BigEndian(cursor.GetCurrent().value.CopyToNewArray());
            first = Math.Min(first ?? offset, offset);
        }

        return first;
    }

    /// <inheritdoc/>
    public void DeleteStorage()
    {
        if (Directory.Exists(_dbPath))
        {
            Directory.Delete(_dbPath, recursive: true);
        }
    }

    /// <inheritdoc/>
    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;

        _dataDb.Dispose();
        _metaDb.Dispose();
        _tsDb.Dispose();
        _env.Dispose();
    }

    /// <inheritdoc/>
    public ValueTask DisposeAsync()
    {
        Dispose();
        return ValueTask.CompletedTask;
    }

    private long? FindBatchOffsetForRead(LightningTransaction txn, long requestedOffset)
    {
        using var cursor = txn.CreateCursor(_dataDb);
        var keyBuffer = new byte[8];
        BinaryPrimitives.WriteInt64BigEndian(keyBuffer, requestedOffset);

        // Try to find the entry at or before the requested offset
        var resultCode = cursor.SetRange(keyBuffer);
        if (resultCode == MDBResultCode.Success)
        {
            var current = cursor.GetCurrent();
            var foundOffset = BinaryPrimitives.ReadInt64BigEndian(current.key.CopyToNewArray());

            // If we found an exact match or a later entry, check if there's a previous entry
            if (foundOffset > requestedOffset)
            {
                var prevResult = cursor.Previous();
                if (prevResult.resultCode == MDBResultCode.Success)
                {
                    var prevCurrent = cursor.GetCurrent();
                    return BinaryPrimitives.ReadInt64BigEndian(prevCurrent.key.CopyToNewArray());
                }
            }
            return foundOffset;
        }

        // If no entry at or after requested offset, try the last entry
        var lastResult = cursor.Last();
        if (lastResult.resultCode == MDBResultCode.Success)
        {
            var lastCurrent = cursor.GetCurrent();
            var lastOffset = BinaryPrimitives.ReadInt64BigEndian(lastCurrent.key.CopyToNewArray());
            if (lastOffset <= requestedOffset)
            {
                return lastOffset;
            }
        }

        // Otherwise try first entry
        var firstResult = cursor.First();
        if (firstResult.resultCode == MDBResultCode.Success)
        {
            var firstCurrent = cursor.GetCurrent();
            return BinaryPrimitives.ReadInt64BigEndian(firstCurrent.key.CopyToNewArray());
        }

        return null;
    }

    private void LoadMetadata()
    {
        using var txn = _env.BeginTransaction(TransactionBeginFlags.ReadOnly);

        if (txn.TryGet(_metaDb, "currentOffset"u8.ToArray(), out var value))
        {
            _currentOffset = BinaryPrimitives.ReadInt64LittleEndian(value.AsSpan());
        }
        if (txn.TryGet(_metaDb, "size"u8.ToArray(), out value))
        {
            _size = BinaryPrimitives.ReadInt64LittleEndian(value.AsSpan());
        }
        if (txn.TryGet(_metaDb, "maxTimestamp"u8.ToArray(), out value))
        {
            _maxTimestamp = BinaryPrimitives.ReadInt64LittleEndian(value.AsSpan());
        }
        if (txn.TryGet(_metaDb, "firstOffset"u8.ToArray(), out value))
        {
            _firstOffset = BinaryPrimitives.ReadInt64LittleEndian(value.AsSpan());
        }
    }

    private void SaveMetadata(LightningTransaction txn, long currentOffset, long size, long maxTimestamp, long firstOffset)
    {
        Save("currentOffset"u8, currentOffset);
        Save("size"u8, size);
        Save("maxTimestamp"u8, maxTimestamp);
        Save("firstOffset"u8, firstOffset);

        void Save(ReadOnlySpan<byte> key, long value)
        {
            var buffer = new byte[8];
            BinaryPrimitives.WriteInt64LittleEndian(buffer, value);
            txn.Put(_metaDb, key.ToArray(), buffer);
        }
    }

    private static (long baseOffset, int recordCount, long maxTimestamp) ParseBatchHeader(ReadOnlySpan<byte> recordBatch)
    {
        var baseOffset = BinaryPrimitives.ReadInt64BigEndian(recordBatch);
        var maxTimestamp = BinaryPrimitives.ReadInt64BigEndian(recordBatch.Slice(35));
        var recordCount = BinaryPrimitives.ReadInt32BigEndian(recordBatch.Slice(57));
        return (baseOffset, recordCount, maxTimestamp);
    }
}
