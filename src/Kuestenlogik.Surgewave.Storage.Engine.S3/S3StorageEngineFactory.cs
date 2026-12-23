using System.Globalization;
using Amazon.S3;
using Kuestenlogik.Surgewave.Storage;

namespace Kuestenlogik.Surgewave.Storage.Engine.S3;

/// <summary>
/// Factory for creating S3-based storage engine instances.
/// </summary>
public sealed class S3StorageEngineFactory : ISurgewaveStorageEngineFactory
{
    private readonly Func<IAmazonS3> _clientFactory;
    private readonly string _bucketName;

    // For what is asked outside of a segment. Not disposed: the factory may hand out one client to all.
    private readonly Lazy<IAmazonS3> _client;
    private readonly string _prefix;
    private readonly ISurgewaveBufferPool? _bufferPool;
    private readonly int _batchFlushCount;
    private readonly int _maxCacheSize;
    private readonly long _defaultMaxSize;

    /// <summary>Creates a factory for segments that are kept in the given bucket.</summary>
    public S3StorageEngineFactory(
        Func<IAmazonS3> clientFactory,
        string bucketName,
        string prefix = "surgewave",
        ISurgewaveBufferPool? bufferPool = null,
        int batchFlushCount = 100,
        int maxCacheSize = 1000,
        long defaultMaxSize = 1024L * 1024 * 1024)
    {
        _clientFactory = clientFactory;
        _client = new Lazy<IAmazonS3>(clientFactory);
        _bucketName = bucketName;
        _prefix = prefix;
        _bufferPool = bufferPool;
        _batchFlushCount = batchFlushCount;
        _maxCacheSize = maxCacheSize;
        _defaultMaxSize = defaultMaxSize;
    }

    /// <inheritdoc/>
    public ISurgewaveStorageEngine Create(string directory, long baseOffset, long maxSize)
    {
        return new S3StorageEngine(
            _clientFactory(),
            _bucketName,
            PrefixOf(directory),
            baseOffset,
            maxSize,
            createNew: true,
            _bufferPool,
            _batchFlushCount,
            _maxCacheSize);
    }

    /// <inheritdoc/>
    public ISurgewaveStorageEngine Open(string directory, long baseOffset)
    {
        return new S3StorageEngine(
            _clientFactory(),
            _bucketName,
            PrefixOf(directory),
            baseOffset,
            _defaultMaxSize,
            createNew: false,
            _bufferPool,
            _batchFlushCount,
            _maxCacheSize);
    }

    /// <summary>The base offsets of the segments there are in the bucket for the directory.</summary>
    internal async Task<IReadOnlyList<long>> FindSegmentsAsync(string directory)
    {
        var prefix = PrefixOf(directory) + "/";
        var found = new List<long>();
        await foreach (var page in S3StorageEngine.ListAsync(_client.Value, _bucketName, prefix, delimiter: "/").ConfigureAwait(false))
        {
            foreach (var segment in page.CommonPrefixes ?? [])
            {
                if (long.TryParse(segment.AsSpan(prefix.Length).TrimEnd('/'), CultureInfo.InvariantCulture, out var baseOffset))
                    found.Add(baseOffset);
            }
        }

        found.Sort();
        return found;
    }

    /// <summary>Deletes what the bucket has for the directory.</summary>
    internal async Task DeleteAsync(string directory)
    {
        await S3StorageEngine.DeleteAsync(_client.Value, _bucketName, PrefixOf(directory) + "/").ConfigureAwait(false);
    }

    private string PrefixOf(string directory) => string.IsNullOrEmpty(directory)
        ? _prefix.TrimEnd('/')
        : $"{_prefix}/{directory.Replace('\\', '/').Trim('/')}";
}
