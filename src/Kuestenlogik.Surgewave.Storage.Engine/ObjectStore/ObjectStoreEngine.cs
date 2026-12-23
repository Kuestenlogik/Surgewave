using System.Buffers.Binary;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Storage;

namespace Kuestenlogik.Surgewave.Storage.Engine.ObjectStore;

/// <summary>
/// Storage engine that writes directly to object storage (S3/Azure/GCP).
/// Local write buffer is flushed to remote on segment roll or flush.
/// Reads use a local LRU cache backed by remote storage.
/// Enables zero-disk stateless broker instances.
/// </summary>
public sealed class ObjectStoreEngine : ISurgewaveStorageEngine
{
    private readonly IObjectStoreProvider _storeProvider;
    private readonly ObjectStoreConfig _config;
    private readonly string _topic;
    private readonly int _partition;
    private readonly long _baseOffset;
    private readonly long _maxSize;
    private readonly ISurgewaveBufferPool _bufferPool;
    private readonly WriteBuffer _writeBuffer;
    private readonly ReadCache _readCache;

    private long _currentOffset;
    private long _totalSize;
    private long _maxTimestamp;
    private long? _firstOffset;
    private bool _disposed;

    private readonly object _stateLock = new();

    // The objects of the segment, in order. What is behind them is in the buffer.
    private readonly List<ObjectStoreChunk> _chunks = [];
    private Timer? _flushTimer;

    /// <summary>Where the objects are noted for the next start of the broker.</summary>
    internal ObjectStoreChunks? Chunks { private get; init; }

    /// <inheritdoc/>
    public long BaseOffset => _baseOffset;

    /// <inheritdoc/>
    public long CurrentOffset => Volatile.Read(ref _currentOffset);

    /// <inheritdoc/>
    public long Size => Volatile.Read(ref _totalSize);

    /// <inheritdoc/>
    public bool IsFull => Size >= _maxSize;

    /// <inheritdoc/>
    public DateTime CreatedAt { get; }

    /// <inheritdoc/>
    public long MaxTimestamp => Volatile.Read(ref _maxTimestamp);

    /// <inheritdoc/>
    public long? FirstOffset => _firstOffset;

    /// <summary>Creates the segment of the partition that begins at the given offset.</summary>
    public ObjectStoreEngine(
        IObjectStoreProvider storeProvider,
        ObjectStoreConfig config,
        string topic,
        int partition,
        long baseOffset,
        long maxSize,
        ISurgewaveBufferPool? bufferPool = null)
    {
        _storeProvider = storeProvider ?? throw new ArgumentNullException(nameof(storeProvider));
        _config = config ?? throw new ArgumentNullException(nameof(config));
        _topic = topic;
        _partition = partition;
        _baseOffset = baseOffset;
        _currentOffset = baseOffset;
        _maxSize = maxSize;
        _bufferPool = bufferPool ?? DefaultSurgewaveBufferPool.Shared;
        CreatedAt = DateTime.UtcNow;

        _writeBuffer = new WriteBuffer(
            config.WriteBufferSizeBytes,
            storeProvider,
            topic,
            partition,
            baseOffset);

        _readCache = new ReadCache(
            config.CacheDirectory,
            config.ReadCacheSizeBytes);
    }

    /// <inheritdoc/>
    public ValueTask<(long baseOffset, int recordCount)> AppendAsync(
        ReadOnlySpan<byte> recordBatch,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        var (batchBaseOffset, recordCount, maxTimestamp) = ParseBatchHeader(recordBatch);

        // Append to write buffer
        _writeBuffer.Append(recordBatch);

        // Update engine-level state
        lock (_stateLock)
        {
            _firstOffset ??= batchBaseOffset;
            Volatile.Write(ref _currentOffset, batchBaseOffset + RecordBatchSpan.OffsetsOf(recordBatch));
            Volatile.Write(ref _totalSize, _totalSize + recordBatch.Length);

            if (maxTimestamp > _maxTimestamp)
            {
                Volatile.Write(ref _maxTimestamp, maxTimestamp);
            }

            _flushTimer ??= new Timer(FlushInBackground, null, _config.FlushInterval, _config.FlushInterval);
        }

        return _writeBuffer.IsFull ? FlushedAsync() : ValueTask.FromResult((batchBaseOffset, recordCount));

        async ValueTask<(long, int)> FlushedAsync()
        {
            await FlushAsync(cancellationToken).ConfigureAwait(false);
            return (batchBaseOffset, recordCount);
        }
    }

    /// <summary>Takes over the objects that are in the store already.</summary>
    internal void Adopt(IReadOnlyCollection<ObjectStoreChunk> chunks)
    {
        if (chunks.Count == 0)
            return;

        lock (_stateLock)
        {
            _chunks.AddRange(chunks.OrderBy(chunk => chunk.Offset));
            _firstOffset = _chunks[0].Offset;
            _currentOffset = _chunks[^1].End;
            _totalSize = _chunks.Sum(chunk => chunk.Size);
            _maxTimestamp = _chunks.Max(chunk => chunk.MaxTimestamp);
        }
    }

    /// <inheritdoc/>
    public ValueTask<(long baseOffset, int recordCount)> AppendAsync(
        ISurgewaveBuffer recordBatch,
        CancellationToken cancellationToken = default)
    {
        return AppendAsync(recordBatch.Span, cancellationToken);
    }

    /// <inheritdoc/>
    public async ValueTask<IStorageReadLease> ReadAsync(
        long startOffset,
        int maxBytes,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        if (startOffset < _baseOffset || startOffset >= CurrentOffset)
        {
            return EmptyStorageReadLease.Instance;
        }

        // Across the objects and into the buffer, up to the size asked for: a reader takes less for the end of the segment,
        // and goes on with the next one.
        var data = await ReadPieceAsync(startOffset, maxBytes, cancellationToken).ConfigureAwait(false);
        while (data.Length > 0 && data.Length < maxBytes && EndOf(data.Span) is var next && next < CurrentOffset)
        {
            var piece = await ReadPieceAsync(next, maxBytes - data.Length, cancellationToken).ConfigureAwait(false);
            if (piece.IsEmpty || piece.Length > maxBytes - data.Length)
                break;

            var both = new byte[data.Length + piece.Length];
            data.CopyTo(both);
            piece.CopyTo(both.AsMemory(data.Length));
            data = both;
        }

        return CreateLease(data);
    }

    private static long EndOf(ReadOnlySpan<byte> batches) => WriteBuffer.ChunkOf(batches, 0).End;

    // From the batch that holds the offset on, or the one before it where the offset is in none; of one object or the buffer.
    private async ValueTask<ReadOnlyMemory<byte>> ReadPieceAsync(long startOffset, int maxBytes, CancellationToken cancellationToken)
    {
        // The buffer first: what leaves it is in the store by then.
        var buffered = _writeBuffer.ReadFromBuffer(startOffset, maxBytes);
        if (!buffered.IsEmpty)
            return buffered;

        ObjectStoreChunk? chunk;
        lock (_stateLock)
            chunk = _chunks.Find(c => c.End > startOffset);
        if (chunk is null)
            return _writeBuffer.ReadFromBuffer(_writeBuffer.FirstOffset ?? startOffset, maxBytes);

        ReadOnlyMemory<byte> rest = await DownloadAsync(chunk, cancellationToken).ConfigureAwait(false);
        while (true)
        {
            var next = (int)RecordBatchSpan.SizeOf(rest.Span);
            if (next >= rest.Length || BinaryPrimitives.ReadInt64BigEndian(rest.Span[next..]) > startOffset)
                break;
            rest = rest[next..];
        }

        return rest[..RecordBatchSpan.WholeBatchesIn(rest.Span, maxBytes)];
    }

    private async Task<byte[]> DownloadAsync(ObjectStoreChunk chunk, CancellationToken cancellationToken)
        => await _readCache.GetOrFetchAsync(
            $"{chunk.Offset}", () => _storeProvider.DownloadAsync(_topic, _partition, chunk.Offset, cancellationToken)).ConfigureAwait(false)
            ?? throw new InvalidDataException($"The object at offset {chunk.Offset} of {_topic}-{_partition} is gone from the store.");

    /// <inheritdoc/>
    public async ValueTask FlushAsync(CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        await FlushBufferAsync(cancellationToken).ConfigureAwait(false);
    }

    private Task FlushBufferAsync(CancellationToken cancellationToken) => _writeBuffer.FlushAsync(
        chunk => Chunks?.Add(chunk),
        chunk =>
        {
            lock (_stateLock)
                _chunks.Add(chunk);
        },
        cancellationToken);

    // What the store does not take now it is offered again: the batches stay in the buffer.
    private async void FlushInBackground(object? state)
    {
        try
        {
            await FlushBufferAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception)
        {
            // The next flush tries it again, and an append says so once the buffer is full.
        }
    }

    /// <inheritdoc/>
    public long? FindOffsetByTimestamp(long targetTimestamp)
    {
        ObjectStoreChunk? chunk;
        lock (_stateLock)
            chunk = _chunks.Find(c => c.MaxTimestamp >= targetTimestamp);
        if (chunk is null)
            return _writeBuffer.FindOffsetByTimestamp(targetTimestamp);

        ReadOnlySpan<byte> rest = DownloadAsync(chunk, CancellationToken.None).GetAwaiter().GetResult();
        while (ParseBatchHeader(rest) is var (offset, _, maxTimestamp))
        {
            if (maxTimestamp >= targetTimestamp)
                return offset;
            rest = rest[(int)RecordBatchSpan.SizeOf(rest)..];
        }

        return null;
    }

    /// <inheritdoc/>
    public void DeleteStorage()
    {
        ObjectStoreChunk[] chunks;
        lock (_stateLock)
            chunks = [.. _chunks];
        Task.WhenAll(chunks.Select(chunk => _storeProvider.DeleteAsync(_topic, _partition, chunk.Offset))).GetAwaiter().GetResult();
    }

    /// <inheritdoc/>
    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;
        _flushTimer?.Dispose();

        // Flush remaining data synchronously on dispose
        try
        {
            FlushBufferAsync(CancellationToken.None).GetAwaiter().GetResult();
        }
        catch
        {
            // Best effort flush on dispose
        }

        _writeBuffer.Dispose();
        _readCache.Dispose();
    }

    /// <inheritdoc/>
    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        _disposed = true;
        _flushTimer?.Dispose();

        try
        {
            await FlushBufferAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch
        {
            // Best effort flush on dispose
        }

        _writeBuffer.Dispose();
        _readCache.Dispose();
    }

    private IStorageReadLease CreateLease(ReadOnlyMemory<byte> data)
    {
        if (data.IsEmpty)
            return EmptyStorageReadLease.Instance;

        // Parse batch boundaries from the data
        var batchOffsets = new List<int>();
        var position = 0;
        var span = data.Span;

        while (position + 12 <= span.Length)
        {
            var batchLength = BinaryPrimitives.ReadInt32BigEndian(span.Slice(position + 8, 4));
            var totalBatchSize = 12 + batchLength;

            if (position + totalBatchSize > span.Length)
                break;

            batchOffsets.Add(position);
            position += totalBatchSize;
        }

        if (batchOffsets.Count == 0)
            return EmptyStorageReadLease.Instance;

        var buffer = _bufferPool.Wrap(data.Slice(0, position));
#pragma warning disable CA2000 // Ownership transferred to StorageReadLease
        return new StorageReadLease(buffer, batchOffsets);
#pragma warning restore CA2000
    }

    private static (long baseOffset, int recordCount, long maxTimestamp) ParseBatchHeader(ReadOnlySpan<byte> recordBatch)
    {
        var baseOffset = BinaryPrimitives.ReadInt64BigEndian(recordBatch);
        var maxTimestamp = BinaryPrimitives.ReadInt64BigEndian(recordBatch.Slice(35));
        var recordCount = BinaryPrimitives.ReadInt32BigEndian(recordBatch.Slice(57));
        return (baseOffset, recordCount, maxTimestamp);
    }
}
