using System.Buffers.Binary;
using System.Collections.Concurrent;
using System.Globalization;
using System.Net;
using System.Text.Json;
using Amazon.S3;
using Amazon.S3.Model;
using Kuestenlogik.Surgewave.Core;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Storage;
using Kuestenlogik.Surgewave.Storage.Engine;

namespace Kuestenlogik.Surgewave.Storage.Engine.S3;

/// <summary>
/// S3-based primary storage engine for serverless/cloud-first deployments.
/// Stores message batches directly in S3 with local index caching.
/// Optimized for cloud-native workloads where durability is prioritized.
/// </summary>
public sealed class S3StorageEngine : ISurgewaveStorageEngine
{
    private readonly IAmazonS3 _s3Client;
    private readonly string _bucketName;
    private readonly string _prefix;
    private readonly long _baseOffset;
    private readonly long _maxSize;
    private readonly ISurgewaveBufferPool _bufferPool;
    private readonly int _batchFlushCount;

    // The batches of the segment in order. One keeps its bytes until it is in the bucket.
    private readonly List<Batch> _batches = [];
    private readonly Lock _gate = new();
    private readonly SemaphoreSlim _flushing = new(1, 1);
    private int _pending;

    // Local cache for recently read batches
    private readonly ConcurrentDictionary<string, byte[]> _batchCache = new();
    private readonly int _maxCacheSize;

    private long _currentOffset;
    private long _size;
    private long _maxTimestamp;
    private bool _disposed;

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
    public long? FirstOffset
    {
        get
        {
            lock (_gate)
                return _batches.Count == 0 ? null : _batches[0].Offset;
        }
    }

    private sealed class Batch(long offset, long end, long timestamp, long size, byte[]? pending = null)
    {
        public long Offset => offset;
        public long End => end;
        public long Timestamp => timestamp;
        public long Size => size;
        public byte[]? Pending { get; set; } = pending;

        public static Batch Of(byte[] data) => new(
            BinaryPrimitives.ReadInt64BigEndian(data),
            BinaryPrimitives.ReadInt64BigEndian(data) + RecordBatchSpan.OffsetsOf(data),
            BinaryPrimitives.ReadInt64BigEndian(data.AsSpan(KafkaConstants.RecordBatch.MaxTimestampOffset)),
            data.Length,
            data);
    }

    /// <summary>Opens the segment kept below the given prefix of the bucket, or creates it.</summary>
    public S3StorageEngine(
        IAmazonS3 s3Client,
        string bucketName,
        string prefix,
        long baseOffset,
        long maxSize,
        bool createNew,
        ISurgewaveBufferPool? bufferPool = null,
        int batchFlushCount = 100,
        int maxCacheSize = 1000)
    {
        _s3Client = s3Client;
        _bucketName = bucketName;
        _prefix = prefix.TrimEnd('/');
        _baseOffset = baseOffset;
        _currentOffset = baseOffset;
        _maxSize = maxSize;
        _bufferPool = bufferPool ?? DefaultSurgewaveBufferPool.Shared;
        _batchFlushCount = batchFlushCount;
        _maxCacheSize = maxCacheSize;
        CreatedAt = DateTime.UtcNow;

        if (!createNew)
        {
            LoadAsync().GetAwaiter().GetResult();
        }
    }

    /// <inheritdoc/>
    public ValueTask<(long baseOffset, int recordCount)> AppendAsync(
        ReadOnlySpan<byte> recordBatch,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        var batch = Batch.Of(recordBatch.ToArray());
        var appended = (batch.Offset, BinaryPrimitives.ReadInt32BigEndian(recordBatch[KafkaConstants.RecordBatch.RecordsCountOffset..]));
        bool isFlushDue;
        lock (_gate)
        {
            Add(batch);
            isFlushDue = ++_pending >= _batchFlushCount;
        }

        return isFlushDue ? FlushedAsync() : ValueTask.FromResult(appended);

        async ValueTask<(long, int)> FlushedAsync()
        {
            await FlushToS3Async(cancellationToken).ConfigureAwait(false);
            return appended;
        }
    }

    private void Add(Batch batch)
    {
        _batches.Add(batch);
        Volatile.Write(ref _maxTimestamp, Math.Max(_maxTimestamp, batch.Timestamp));
        Volatile.Write(ref _currentOffset, batch.End);
        Volatile.Write(ref _size, _size + batch.Size);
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

        var batchOffsets = new List<int>();
        var batches = new List<byte[]>();
        var totalBytes = 0;

        for (var index = IndexOf(startOffset); ; index++)
        {
            Batch batch;
            byte[]? data;
            lock (_gate)
            {
                if (index >= _batches.Count)
                    break;
                batch = _batches[index];
                data = batch.Pending;
            }

            if (totalBytes > 0 && totalBytes + batch.Size > maxBytes)
                break;

            data ??= await FetchAsync(batch.Offset, cancellationToken).ConfigureAwait(false);
            batchOffsets.Add(totalBytes);
            batches.Add(data);
            totalBytes += data.Length;
        }

        if (totalBytes == 0)
        {
            return EmptyStorageReadLease.Instance;
        }

        var combined = new byte[totalBytes];
        var position = 0;
        foreach (var batch in batches)
        {
            batch.CopyTo(combined, position);
            position += batch.Length;
        }

        var buffer = _bufferPool.Wrap(combined);
        var lease = new StorageReadLease(buffer, batchOffsets);

        return lease;
    }

    /// <inheritdoc/>
    public async ValueTask FlushAsync(CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        await FlushToS3Async(cancellationToken);
    }

    /// <inheritdoc/>
    public long? FindOffsetByTimestamp(long targetTimestamp)
    {
        lock (_gate)
            return _batches.Find(batch => batch.Timestamp >= targetTimestamp)?.Offset;
    }

    /// <inheritdoc/>
    public void DeleteStorage() => DeleteAsync(_s3Client, _bucketName, SegmentPrefix).GetAwaiter().GetResult();

    /// <summary>Deletes every object below the prefix.</summary>
    internal static async Task DeleteAsync(IAmazonS3 client, string bucketName, string prefix)
    {
        await foreach (var page in ListAsync(client, bucketName, prefix).ConfigureAwait(false))
        {
            foreach (var item in page.S3Objects ?? [])
                await client.DeleteObjectAsync(bucketName, item.Key).ConfigureAwait(false);
        }
    }

    /// <summary>What is below the prefix, a page of up to a thousand keys at a time.</summary>
    internal static async IAsyncEnumerable<ListObjectsV2Response> ListAsync(
        IAmazonS3 client, string bucketName, string prefix, string? delimiter = null)
    {
        var request = new ListObjectsV2Request { BucketName = bucketName, Prefix = prefix, Delimiter = delimiter };
        ListObjectsV2Response page;
        do
        {
            page = await client.ListObjectsV2Async(request).ConfigureAwait(false);
            yield return page;
            request.ContinuationToken = page.NextContinuationToken;
        }
        while (page.IsTruncated == true);
    }

    /// <inheritdoc/>
    public void Dispose() => DisposeAsync().AsTask().GetAwaiter().GetResult();

    /// <inheritdoc/>
    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        _disposed = true;

        await FlushToS3Async(CancellationToken.None).ConfigureAwait(false);
        _flushing.Dispose();
    }

    // A batch counts as written once it is in the bucket: until then it is read from here, and tried again with the next
    // flush where the bucket did not take it.
    private async Task FlushToS3Async(CancellationToken cancellationToken)
    {
        await _flushing.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            List<Batch> toFlush;
            lock (_gate)
                toFlush = _batches.FindAll(batch => batch.Pending is not null);
            if (toFlush.Count == 0)
                return;

            await Task.WhenAll(toFlush.Select(batch => UploadAsync(batch, cancellationToken))).ConfigureAwait(false);
            await SaveIndexAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _flushing.Release();
        }
    }

    private async Task UploadAsync(Batch batch, CancellationToken cancellationToken)
    {
        var key = KeyOf(batch.Offset);
        var data = batch.Pending!;
        await PutAsync(key, data, "application/octet-stream", cancellationToken).ConfigureAwait(false);
        AddToCache(key, data);
        lock (_gate)
        {
            batch.Pending = null;
            _pending--;
        }
    }

    private async Task PutAsync(string key, byte[] data, string contentType, CancellationToken cancellationToken)
    {
        using var stream = new MemoryStream(data);
        await _s3Client.PutObjectAsync(
            new PutObjectRequest { BucketName = _bucketName, Key = key, InputStream = stream, ContentType = contentType },
            cancellationToken).ConfigureAwait(false);
    }

    // A batch that is missing is an error. To leave it out would be to tell the reader that there is none.
    private async Task<byte[]> FetchAsync(long offset, CancellationToken cancellationToken)
    {
        var key = KeyOf(offset);
        if (_batchCache.TryGetValue(key, out var cached))
            return cached;

        var data = await GetAsync(key, cancellationToken).ConfigureAwait(false);
        AddToCache(key, data);
        return data;
    }

    private async Task<byte[]> GetAsync(string key, CancellationToken cancellationToken)
    {
        using var response = await _s3Client.GetObjectAsync(_bucketName, key, cancellationToken).ConfigureAwait(false);
        using var data = new MemoryStream();
        await response.ResponseStream.CopyToAsync(data, cancellationToken).ConfigureAwait(false);
        return data.ToArray();
    }

    private void AddToCache(string key, byte[] data)
    {
        // Simple LRU-ish eviction: remove oldest entries when over limit
        while (_batchCache.Count >= _maxCacheSize && _batchCache.Keys.FirstOrDefault() is { } keyToRemove)
            _batchCache.TryRemove(keyToRemove, out _);

        _batchCache[key] = data;
    }

    // The batches are those in the bucket. The index saves reading each of them for its end and its timestamp; one it does
    // not know, because the broker stopped before the index was written, is read.
    private async Task LoadAsync()
    {
        var indexed = await LoadIndexAsync().ConfigureAwait(false);
        await foreach (var page in ListAsync(_s3Client, _bucketName, SegmentPrefix).ConfigureAwait(false))
        {
            foreach (var item in page.S3Objects ?? [])
            {
                if (!item.Key.EndsWith(BatchSuffix, StringComparison.Ordinal))
                    continue;

                var offset = long.Parse(item.Key.AsSpan(SegmentPrefix.Length, item.Key.Length - SegmentPrefix.Length - BatchSuffix.Length), CultureInfo.InvariantCulture);
                if (indexed.TryGetValue(offset, out var entry) && entry.End > offset && entry.Size == item.Size)
                {
                    Add(new Batch(offset, entry.End, entry.Timestamp, entry.Size));
                    continue;
                }

                var batch = Batch.Of(await GetAsync(item.Key, CancellationToken.None).ConfigureAwait(false));
                batch.Pending = null;
                Add(batch);
            }
        }
    }

    private async Task<Dictionary<long, S3IndexEntry>> LoadIndexAsync()
    {
        try
        {
            var json = await GetAsync(SegmentPrefix + IndexName, CancellationToken.None).ConfigureAwait(false);
            return JsonSerializer.Deserialize<S3Index>(json)!.Offsets.ToDictionary(entry => entry.Offset);
        }
        catch (Exception ex) when (ex is AmazonS3Exception { StatusCode: HttpStatusCode.NotFound } or JsonException or ArgumentException)
        {
            return [];
        }
    }

    private Task SaveIndexAsync(CancellationToken cancellationToken)
    {
        S3Index index;
        lock (_gate)
        {
            index = new S3Index
            {
                Offsets = [.. _batches.Where(batch => batch.Pending is null)
                    .Select(batch => new S3IndexEntry { Offset = batch.Offset, End = batch.End, Timestamp = batch.Timestamp, Size = batch.Size })],
            };
        }

        return PutAsync(SegmentPrefix + IndexName, JsonSerializer.SerializeToUtf8Bytes(index), "application/json", cancellationToken);
    }

    private string SegmentPrefix => $"{_prefix}/{_baseOffset:D20}/";

    private string KeyOf(long offset) => $"{SegmentPrefix}{offset:D20}{BatchSuffix}";

    // The batch that holds the offset, or the one before it where the offset is in none.
    private int IndexOf(long offset)
    {
        lock (_gate)
        {
            int low = 0, high = _batches.Count - 1;
            while (low < high)
            {
                var middle = low + (high - low + 1) / 2;
                if (_batches[middle].Offset <= offset)
                    low = middle;
                else
                    high = middle - 1;
            }

            return low;
        }
    }

    private const string BatchSuffix = ".batch";
    private const string IndexName = "_index.json";

    private sealed class S3Index
    {
        public List<S3IndexEntry> Offsets { get; set; } = [];
    }

    private sealed class S3IndexEntry
    {
        public long Offset { get; set; }
        public long End { get; set; }
        public long Timestamp { get; set; }
        public long Size { get; set; }
    }
}
