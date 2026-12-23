using System.Collections.Concurrent;
using System.Globalization;
using Kuestenlogik.Surgewave.Storage;

namespace Kuestenlogik.Surgewave.Storage.Engine.ObjectStore;

/// <summary>
/// Factory for creating ObjectStoreEngine instances.
/// Each engine maps to a topic-partition segment backed by object storage.
/// </summary>
public sealed class ObjectStoreEngineFactory : ISurgewaveStorageEngineFactory
{
    private readonly IObjectStoreProvider _storeProvider;
    private readonly ObjectStoreConfig _config;
    private readonly ISurgewaveBufferPool? _bufferPool;
    private readonly ConcurrentDictionary<string, ObjectStoreChunks> _chunks = new();

    /// <summary>Creates a factory for segments that are kept in the given object store.</summary>
    public ObjectStoreEngineFactory(
        IObjectStoreProvider storeProvider,
        ObjectStoreConfig config,
        ISurgewaveBufferPool? bufferPool = null)
    {
        _storeProvider = storeProvider ?? throw new ArgumentNullException(nameof(storeProvider));
        _config = config ?? throw new ArgumentNullException(nameof(config));
        _bufferPool = bufferPool;
    }

    /// <inheritdoc/>
    public ISurgewaveStorageEngine Create(string directory, long baseOffset, long maxSize) => EngineOf(directory, baseOffset, maxSize);

    /// <inheritdoc/>
    public ISurgewaveStorageEngine Open(string directory, long baseOffset)
    {
        var (topic, partition) = ParseDirectoryPath(directory);
        var chunks = ReadAsync().GetAwaiter().GetResult();
        var engine = EngineOf(directory, baseOffset, _config.DefaultMaxSegmentSize);
        engine.Adopt(chunks);
        return engine;

        async Task<List<ObjectStoreChunk>> ReadAsync()
        {
            var ofTheSegment = new List<ObjectStoreChunk>();
            foreach (var offset in await _storeProvider.ListSegmentOffsetsAsync(topic, partition).ConfigureAwait(false))
            {
                var known = ChunksOf(directory).Find(offset);
                if ((known?.Segment ?? offset) != baseOffset)
                    continue;
                if (known is null)
                {
                    var data = await _storeProvider.DownloadAsync(topic, partition, offset).ConfigureAwait(false)
                        ?? throw new InvalidDataException($"The object at offset {offset} of {topic}-{partition} is gone from the store.");
                    ChunksOf(directory).Add(known = WriteBuffer.ChunkOf(data, baseOffset));
                }

                ofTheSegment.Add(known);
            }

            return ofTheSegment;
        }
    }

    /// <summary>The base offsets of the segments the store has for the partition. An object nothing is known of is one of its own.</summary>
    internal IReadOnlyList<long> FindSegments(string directory)
    {
        var (topic, partition) = ParseDirectoryPath(directory);
        var offsets = _storeProvider.ListSegmentOffsetsAsync(topic, partition).GetAwaiter().GetResult();
        return [.. offsets.Select(offset => ChunksOf(directory).Find(offset)?.Segment ?? offset).Distinct().Order()];
    }

    /// <summary>Deletes what the store has of the partition.</summary>
    internal async Task DeleteAsync(string directory)
    {
        var (topic, partition) = ParseDirectoryPath(directory);
        foreach (var offset in await _storeProvider.ListSegmentOffsetsAsync(topic, partition).ConfigureAwait(false))
            await _storeProvider.DeleteAsync(topic, partition, offset).ConfigureAwait(false);
        ChunksOf(directory).Clear();
        _chunks.TryRemove(directory, out _);
    }

    private ObjectStoreEngine EngineOf(string directory, long baseOffset, long maxSize)
    {
        // For object store, the directory is used to derive topic/partition path
        var (topic, partition) = ParseDirectoryPath(directory);
        return new ObjectStoreEngine(_storeProvider, _config, topic, partition, baseOffset, maxSize, _bufferPool)
        {
            Chunks = ChunksOf(directory),
        };
    }

    private ObjectStoreChunks ChunksOf(string directory) => _chunks.GetOrAdd(directory, static d => new ObjectStoreChunks(d));

    /// <summary>
    /// The topic and the partition a directory is for: <c>…/{topic}/partition-{partition}</c>, as a broker lays them out,
    /// <c>…/{topic}/{partition}</c> or <c>…/{topic}-{partition}</c>, or else its name and partition 0.
    /// </summary>
    internal static (string Topic, int Partition) ParseDirectoryPath(string directory)
    {
        const string partitionPrefix = "partition-";
        var parts = directory.Replace('\\', '/').TrimEnd('/').Split('/');
        var last = parts[^1];
        if (last.Length == 0)
            return ("default", 0);

        if (parts.Length >= 2)
        {
            var number = last.StartsWith(partitionPrefix, StringComparison.Ordinal) ? last.AsSpan(partitionPrefix.Length) : last;
            if (int.TryParse(number, NumberStyles.None, CultureInfo.InvariantCulture, out var partition))
                return (parts[^2], partition);
        }

        var dash = last.LastIndexOf('-');
        return dash > 0 && int.TryParse(last.AsSpan(dash + 1), NumberStyles.None, CultureInfo.InvariantCulture, out var of)
            ? (last[..dash], of)
            : (last, 0);
    }
}
