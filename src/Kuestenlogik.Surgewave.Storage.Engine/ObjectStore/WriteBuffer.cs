using System.Buffers.Binary;
using Kuestenlogik.Surgewave.Core.Storage;

namespace Kuestenlogik.Surgewave.Storage.Engine.ObjectStore;

/// <summary>
/// In-memory write buffer that accumulates record batches and flushes to remote storage.
/// Thread-safe for concurrent appends via SpinLock for minimal contention.
/// </summary>
internal sealed class WriteBuffer : IDisposable
{
    private byte[] _data;
    private int _writePosition;
    private readonly long _maxSizeBytes;
    private readonly IObjectStoreProvider _storeProvider;
    private readonly string _topic;
    private readonly int _partition;

    // Offset index: maps batch baseOffset -> buffer position
    private readonly Dictionary<long, int> _offsetIndex = new();
    private readonly List<long> _offsetsInOrder = [];

    // The timestamp of each batch, in the order of the offsets
    private readonly List<long> _timestamps = [];
    private readonly SemaphoreSlim _flushing = new(1, 1);

    private long _currentOffset;
    private readonly long _baseOffset;
    private long _maxTimestamp;
    private long? _firstOffset;
    private bool _disposed;

    private SpinLock _spinLock = new(enableThreadOwnerTracking: false);

    /// <summary>
    /// Whether the buffer has reached its maximum size.
    /// </summary>
    public bool IsFull => _writePosition >= _maxSizeBytes;

    /// <summary>
    /// Current write offset (next offset to be written).
    /// </summary>
    public long CurrentOffset => Volatile.Read(ref _currentOffset);

    /// <summary>
    /// Current size of buffered data in bytes.
    /// </summary>
    public int CurrentSize => _writePosition;

    /// <summary>
    /// Maximum timestamp across all buffered batches.
    /// </summary>
    public long MaxTimestamp => Volatile.Read(ref _maxTimestamp);

    /// <summary>
    /// First offset in the buffer, or null if empty.
    /// </summary>
    public long? FirstOffset => _firstOffset;

    public WriteBuffer(
        long maxSizeBytes,
        IObjectStoreProvider storeProvider,
        string topic,
        int partition,
        long baseOffset)
    {
        _maxSizeBytes = maxSizeBytes;
        _storeProvider = storeProvider;
        _topic = topic;
        _partition = partition;
        _baseOffset = baseOffset;
        _currentOffset = baseOffset;
        _data = new byte[Math.Min(1024 * 1024, (int)Math.Min(maxSizeBytes, int.MaxValue))];
    }

    /// <summary>
    /// Append a record batch to the buffer.
    /// </summary>
    /// <returns>Tuple of (baseOffset, recordCount) for the appended batch.</returns>
    public (long baseOffset, int recordCount) Append(ReadOnlySpan<byte> data)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        var (batchBaseOffset, recordCount, maxTimestamp) = ParseBatchHeader(data);

        var lockTaken = false;
        try
        {
            _spinLock.Enter(ref lockTaken);

            EnsureCapacity(_writePosition + data.Length);

            var position = _writePosition;
            data.CopyTo(_data.AsSpan(_writePosition));
            _writePosition += data.Length;

            // Update indexes
            _offsetIndex[batchBaseOffset] = position;
            _offsetsInOrder.Add(batchBaseOffset);

            _timestamps.Add(maxTimestamp);
            if (maxTimestamp > _maxTimestamp)
            {
                Volatile.Write(ref _maxTimestamp, maxTimestamp);
            }

            _firstOffset ??= batchBaseOffset;
            Volatile.Write(ref _currentOffset, batchBaseOffset + RecordBatchSpan.OffsetsOf(data));

            return (batchBaseOffset, recordCount);
        }
        finally
        {
            if (lockTaken) _spinLock.Exit();
        }
    }

    /// <summary>
    /// Writes what is buffered to the store as one object, and drops it from the buffer once it is there: it is read from
    /// here until then, and stays for the next try where the store did not take it.
    /// </summary>
    /// <param name="uploading">Told of the object before it is uploaded.</param>
    /// <param name="uploaded">Told of the object once it is in the store.</param>
    /// <param name="cancellationToken">Cancels the operation.</param>
    public async Task FlushAsync(
        Action<ObjectStoreChunk>? uploading, Action<ObjectStoreChunk>? uploaded, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        await _flushing.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            byte[] data;
            int batches;
            var lockTaken = false;
            try
            {
                _spinLock.Enter(ref lockTaken);
                if (_writePosition == 0) return;
                data = _data.AsSpan(0, _writePosition).ToArray();
                batches = _offsetsInOrder.Count;
            }
            finally
            {
                if (lockTaken) _spinLock.Exit();
            }

            var chunk = ChunkOf(data, _baseOffset);
            uploading?.Invoke(chunk);
            await _storeProvider.UploadAsync(_topic, _partition, chunk.Offset, data, cancellationToken).ConfigureAwait(false);
            uploaded?.Invoke(chunk);
            Drop(data.Length, batches);
        }
        finally
        {
            _flushing.Release();
        }
    }

    /// <summary>Flush buffer contents to remote storage and clear the buffer.</summary>
    public Task FlushAsync(CancellationToken cancellationToken = default) => FlushAsync(null, null, cancellationToken);

    /// <summary>What there is to know of an object that holds these batches.</summary>
    internal static ObjectStoreChunk ChunkOf(ReadOnlySpan<byte> batches, long segment)
    {
        long offset = BinaryPrimitives.ReadInt64BigEndian(batches), end = offset, maxTimestamp = 0;
        for (var rest = batches; rest.Length > 0; rest = rest[(int)RecordBatchSpan.SizeOf(rest)..])
        {
            end = BinaryPrimitives.ReadInt64BigEndian(rest) + RecordBatchSpan.OffsetsOf(rest);
            maxTimestamp = Math.Max(maxTimestamp, ParseBatchHeader(rest).maxTimestamp);
        }

        return new(offset, segment, end, maxTimestamp, batches.Length);
    }

    private void Drop(int bytes, int batches)
    {
        var lockTaken = false;
        try
        {
            _spinLock.Enter(ref lockTaken);
            _data.AsSpan(bytes, _writePosition - bytes).CopyTo(_data);
            _writePosition -= bytes;

            _offsetsInOrder.RemoveRange(0, batches);
            _offsetIndex.Clear();
            _timestamps.RemoveRange(0, batches);
            var position = 0;
            foreach (var offset in _offsetsInOrder)
            {
                _offsetIndex[offset] = position;
                position += (int)RecordBatchSpan.SizeOf(_data.AsSpan(position));
            }

            _firstOffset = _offsetsInOrder.Count > 0 ? _offsetsInOrder[0] : null;
        }
        finally
        {
            if (lockTaken) _spinLock.Exit();
        }
    }

    /// <summary>
    /// Read data from the current buffer starting at the given offset.
    /// </summary>
    /// <returns>Read-only memory containing the requested data, or empty if offset not found.</returns>
    public ReadOnlyMemory<byte> ReadFromBuffer(long startOffset, int maxBytes)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        var lockTaken = false;
        try
        {
            _spinLock.Enter(ref lockTaken);

            if (_offsetsInOrder.Count == 0 || _writePosition == 0)
                return ReadOnlyMemory<byte>.Empty;

            // Find the batch containing or after the requested offset
            var batchOffset = FindBatchOffsetForRead(startOffset);
            if (batchOffset == null || !_offsetIndex.TryGetValue(batchOffset.Value, out var startPosition))
                return ReadOnlyMemory<byte>.Empty;

            var length = RecordBatchSpan.WholeBatchesIn(_data.AsSpan(startPosition, _writePosition - startPosition), maxBytes);

            if (length <= 0)
                return ReadOnlyMemory<byte>.Empty;

            // Copy data out to avoid holding lock dependencies
            var result = new byte[length];
            _data.AsSpan(startPosition, length).CopyTo(result);
            return result;
        }
        finally
        {
            if (lockTaken) _spinLock.Exit();
        }
    }

    /// <summary>
    /// Find the offset of the first batch with timestamp >= targetTimestamp.
    /// </summary>
    public long? FindOffsetByTimestamp(long targetTimestamp)
    {
        var lockTaken = false;
        try
        {
            _spinLock.Enter(ref lockTaken);

            var index = _timestamps.FindIndex(timestamp => timestamp >= targetTimestamp);
            return index < 0 ? null : _offsetsInOrder[index];
        }
        finally
        {
            if (lockTaken) _spinLock.Exit();
        }
    }

    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;
        _data = [];
        _offsetIndex.Clear();
        _offsetsInOrder.Clear();
        _timestamps.Clear();
        _flushing.Dispose();
    }

    private void EnsureCapacity(int required)
    {
        if (required <= _data.Length)
            return;

        var newSize = Math.Max(_data.Length * 2, required);
        newSize = Math.Max((int)Math.Min(newSize, Math.Min(_maxSizeBytes * 2, int.MaxValue)), required);

        var newData = new byte[newSize];
        _data.AsSpan(0, _writePosition).CopyTo(newData);
        _data = newData;
    }

    private long? FindBatchOffsetForRead(long requestedOffset)
    {
        if (_offsetsInOrder.Count == 0)
            return null;

        int left = 0, right = _offsetsInOrder.Count - 1, result = -1;
        while (left <= right)
        {
            int mid = left + (right - left) / 2;
            if (_offsetsInOrder[mid] <= requestedOffset)
            {
                result = mid;
                left = mid + 1;
            }
            else
            {
                right = mid - 1;
            }
        }

        return result >= 0 ? _offsetsInOrder[result] : null;
    }

    private static (long baseOffset, int recordCount, long maxTimestamp) ParseBatchHeader(ReadOnlySpan<byte> recordBatch)
    {
        var baseOffset = BinaryPrimitives.ReadInt64BigEndian(recordBatch);
        var maxTimestamp = BinaryPrimitives.ReadInt64BigEndian(recordBatch.Slice(35));
        var recordCount = BinaryPrimitives.ReadInt32BigEndian(recordBatch.Slice(57));
        return (baseOffset, recordCount, maxTimestamp);
    }
}
