using System.Collections.Concurrent;
using System.Diagnostics;
using Kuestenlogik.Surgewave.Core.Configuration;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Pipeline;
using Kuestenlogik.Surgewave.Core.Util;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Core.Storage;

/// <summary>
/// Manages all topic partition logs with built-in Channel-based pipeline for optimal performance
/// </summary>
public sealed class LogManager : IDisposable
{
    private readonly string _dataDirectory;

    /// <summary>
    /// Absolute or relative path to the data directory holding every topic's
    /// log segments. Surfaced read-only so admin paths (KIP-1106
    /// <c>DescribeLogDirs</c>, ops dashboards) can answer "where is the data"
    /// without each caller threading the value separately.
    /// </summary>
    public string DataDirectory { get; }

    /// <summary>
    /// The log directory every partition log of this manager lives in, with its stable id and whether it is still
    /// online (#162). One per broker: Surgewave keeps all of a broker's partition logs in its one data directory, so a
    /// failure of that directory is a failure of every replica the broker hosts.
    /// </summary>
    public LogDirectory LogDirectory { get; }

    /// <summary>The ids of this broker's log directories that are offline — what its heartbeat reports (#162).</summary>
    public IReadOnlyList<Guid> OfflineLogDirectoryIds => LogDirectory.IsOffline ? [LogDirectory.Id] : [];
    private readonly ILogSegmentFactory _segmentFactory;
    private readonly ConcurrentDictionary<TopicPartition, IPartitionLog> _logs = new();
    private readonly ConcurrentDictionary<TopicPartition, object> _logCreationLocks = new();
    private readonly ConcurrentDictionary<string, TopicMetadata> _topics = new();
    private readonly ChangeSignal _topicsChanged = new();
    private volatile ITopicCreator? _topicCreator;
    private volatile ITopicConfigWriter? _topicConfigWriter;
    private volatile IPartitionLeaders? _partitionLeaders;
    private readonly ConcurrentDictionary<Guid, string> _topicIdToName = new(); // TopicId → TopicName mapping

    // Channel-based write pipeline
    private readonly WriteChannelPipeline _writePipeline;
    private readonly CancellationTokenSource _shutdownCts = new();

    // Retention
    private readonly Task? _retentionTask;
    private readonly TimeSpan _retentionCheckInterval;

    // Compaction
    private readonly ConcurrentDictionary<TopicPartition, PartitionCompactionStats> _compactionStats = new();
    private readonly CompactionConfig _compactionConfig;
    private readonly LogCompactor _compactor;
    private readonly Task? _compactionTask;
    private readonly TimeSpan _compactionCheckInterval;

    // Metadata persistence
    private readonly TopicsMetadataPersistence _metadataPersistence;

    // Logging
    private readonly ILogger<LogManager>? _logger;

    // Topic lifecycle hooks (KIP-1010). Stored in a ConcurrentBag so registrations are
    // lock-free and ordering reflects registration order. Hooks fire after the topic
    // mutation has been applied — they observe, they don't veto.
    private readonly ConcurrentBag<ITopicLifecycleHook> _topicHooks = new();

    private bool _disposed;

    /// <summary>Opens the log in the given directory with the segments that are there.</summary>
    public LogManager(
        string dataDirectory,
        ILogSegmentFactory? segmentFactory = null,
        int writeWorkers = 0, // 0 = auto (2x processor count, min 8)
        int writeChannelCapacity = 10000,
        int writeBatchSize = 100, // Batch size for high throughput
        RetentionPolicy? retentionPolicy = null,
        TimeSpan? retentionCheckInterval = null,
        CompactionConfig? compactionConfig = null,
        TimeSpan? compactionCheckInterval = null,
        bool persistTopicsToFile = true,
        ILogger<LogManager>? logger = null,
        StorageBackend? storageBackend = null)
    {
        _dataDirectory = dataDirectory;
        DataDirectory = dataDirectory;
        _segmentFactory = segmentFactory ?? (storageBackend.HasValue
            ? LogSegmentFactories.Create(storageBackend.Value)
            : throw new ArgumentNullException(nameof(segmentFactory),
                "Either segmentFactory or storageBackend must be provided. " +
                "Use FileLogSegmentFactory from Kuestenlogik.Surgewave.Storage.FileSystem or MemoryLogSegmentFactory from Kuestenlogik.Surgewave.Storage.Memory."));
        _logger = logger;
        var retention = retentionPolicy ?? RetentionPolicy.Default;
        Retention = () => retention;
        _retentionCheckInterval = retentionCheckInterval ?? TimeSpan.FromMinutes(5);
        _compactionConfig = compactionConfig ?? CompactionConfig.Default;
        _compactionCheckInterval = compactionCheckInterval ?? TimeSpan.FromMinutes(15);
        _compactor = new LogCompactor(_compactionConfig);

        // Only create directories for persistent storage
        if (_segmentFactory.IsPersistent)
        {
            Directory.CreateDirectory(dataDirectory);
        }

        LogDirectory = LogDirectory.Open(dataDirectory, _segmentFactory.IsPersistent, logger);

        // Initialize metadata persistence and load existing topics
        _metadataPersistence = new TopicsMetadataPersistence(dataDirectory, _segmentFactory, LogDirectory, persistTopicsToFile);
        _metadataPersistence.Load(_topics, _topicIdToName, _logs);

        // Auto-detect write workers: 2x processor count with minimum of 8 for good parallelism
        var workerCount = writeWorkers > 0 ? writeWorkers : Math.Max(8, Environment.ProcessorCount * 2);
        _writePipeline = new WriteChannelPipeline(workerCount, writeChannelCapacity, writeBatchSize, GetOrCreateLog, _shutdownCts);

        // Runs without a retention of the broker's too: a topic can have its own.
        _retentionTask = Task.Run(() => RetentionWorkerAsync(_shutdownCts.Token));

        // Start compaction worker (always runs, but only compacts topics with compact policy)
        _compactionTask = Task.Run(() => CompactionWorkerAsync(_shutdownCts.Token));
    }

    /// <summary>The broker's <c>message.max.bytes</c>, asked at every produce as it can change while the broker runs (#303).</summary>
    public Func<int> MaxMessageBytes { get; init; } = static () => MessageSizeLimit.Default;

    /// <summary>
    /// The broker's <c>log.retention.*</c>, for a topic without a retention of its own. Asked at every run, as it can change
    /// while the broker runs.
    /// </summary>
    public Func<RetentionPolicy> Retention { get; init; }

    /// <summary>
    /// The broker's <c>log.segment.bytes</c>, for a topic without <c>segment.bytes</c>. Asked when the log of a partition is
    /// opened.
    /// </summary>
    public Func<long> SegmentBytes { get; init; } = static () => ILogSegment.DefaultMaxSegmentSize;

    /// <summary>What <paramref name="topic"/> takes for the size of a message: its own bound, or the broker's.</summary>
    public long MaxMessageBytesOf(TopicMetadata? topic)
        => topic is null ? MaxMessageBytes() : ConfigParser.GetMaxMessageBytes(topic.Config, MaxMessageBytes());

    /// <summary>Why a record of <paramref name="payloadBytes"/> is too large for <paramref name="topic"/>; null where it is not.</summary>
    public string? RefusalForSize(string topic, long payloadBytes)
    {
        var limit = MaxMessageBytesOf(KnownTopic(topic));
        var size = MessageSizeLimit.SizeOf(payloadBytes);
        return size > limit ? MessageSizeLimit.Refusal(topic, size, limit) : null;
    }

    /// <summary>
    /// Hands every topic creation to the cluster from now on (#214): through the controller into the metadata log. A
    /// broker in a cluster sets it at its start; without it, topics are created here.
    /// </summary>
    public void RouteTopicCreation(ITopicCreator creator) => _topicCreator = creator;

    /// <summary>
    /// Hands every topic config change to the cluster from now on (#119): through the controller into the metadata log,
    /// from which every broker hosting the topic applies it. A broker in a cluster sets it at its start; without it,
    /// configs are changed here.
    /// </summary>
    public void RouteTopicConfigChanges(ITopicConfigWriter writer) => _topicConfigWriter = writer;

    /// <summary>
    /// Hands the broker's own records to the leaders of the cluster from now on (<see cref="AppendAtLeaderAsync"/>,
    /// #233). A broker in a cluster sets it at its start; without it, it leads all it has.
    /// </summary>
    public void RouteAppends(IPartitionLeaders leaders) => _partitionLeaders = leaders;

    /// <summary>
    /// Appends a record batch of the broker's own where the partition is led (#233): here, or on the broker that leads
    /// it. <see cref="AppendBatchAsync(TopicPartition, byte[], CancellationToken)"/> writes to the local log whoever
    /// leads the partition, and what is written so to another's is on no replica and read by no consumer.
    /// </summary>
    /// <exception cref="NotAppendedAtLeaderException">Another broker leads the partition and did not take the records.</exception>
    public async ValueTask<long> AppendAtLeaderAsync(TopicPartition partition, byte[] recordBatch, CancellationToken cancellationToken = default)
    {
        if (_partitionLeaders is not { } leaders || !leaders.IsNotLedHere(partition))
            return await AppendBatchAsync(partition, recordBatch, cancellationToken).ConfigureAwait(false);

        return await leaders.AppendAtLeaderAsync(partition, recordBatch, cancellationToken).ConfigureAwait(false)
            ?? throw new NotAppendedAtLeaderException(partition);
    }

    /// <summary>
    /// Creates a topic whose partitions this broker leads (#233), as <see cref="CreateTopicAsync"/> does otherwise: for
    /// what is served from the broker's own log.
    /// </summary>
    public Task<TopicMetadata> CreateTopicLedHereAsync(
        string topicName, int partitionCount, Dictionary<string, string>? config = null, CancellationToken cancellationToken = default)
        => RoutesTopicCreation && _partitionLeaders is { } leaders
            ? CreateTopicWithReplicaAssignmentAsync(
                topicName, [.. Enumerable.Repeat<IReadOnlyList<int>>([leaders.LocalBrokerId], partitionCount)], config, cancellationToken)
            : CreateTopicAsync(topicName, partitionCount, config: config, cancellationToken: cancellationToken);

    /// <summary>
    /// Creates a topic — the one way to, whatever the entry point (#214). In a cluster it goes through the controller
    /// into the metadata log (<see cref="RouteTopicCreation"/>) and completes once this broker knows the topic; a
    /// topic created on one broker alone was gone after a restart. Without a cluster it is created here.
    /// </summary>
    /// <exception cref="InvalidOperationException">The topic exists already.</exception>
    /// <exception cref="TopicNotCreatedException">In a cluster: no controller took the topic now; asking again may.</exception>
    public Task<TopicMetadata> CreateTopicAsync(
        string topicName,
        int partitionCount,
        short replicationFactor = 1,
        Dictionary<string, string>? config = null,
        CancellationToken cancellationToken = default)
    {
        RefuseReserved(config?.Keys);
        return CreateAnyTopicAsync(topicName, partitionCount, replicationFactor, config, cancellationToken);
    }

    /// <summary>
    /// Creates a topic that mirrors <paramref name="sourceTopic"/> of the cluster <paramref name="linkId"/> leads to
    /// (#7), as <see cref="CreateTopicAsync"/> creates any other: read-only until <see cref="StopMirroringAsync"/>.
    /// </summary>
    public Task<TopicMetadata> CreateMirrorTopicAsync(
        string topicName, string linkId, string sourceTopic, int partitionCount, short replicationFactor,
        IReadOnlyDictionary<string, string>? config = null, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(linkId);
        RefuseReserved(config?.Keys);
        var mirrored = new Dictionary<string, string>(config ?? new Dictionary<string, string>())
        {
            [MirrorTopicConfig.Link] = linkId,
            [MirrorTopicConfig.Source] = sourceTopic,
        };
        return CreateAnyTopicAsync(topicName, partitionCount, replicationFactor, mirrored, cancellationToken);
    }

    private Task<TopicMetadata> CreateAnyTopicAsync(
        string topicName, int partitionCount, short replicationFactor, Dictionary<string, string>? config, CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        return _topicCreator is { } creator
            ? creator.CreateTopicAsync(topicName, partitionCount, replicationFactor, config, replicaAssignment: null, cancellationToken)
            : CreateLocalTopicAsync(topicName, partitionCount, replicationFactor, config, cancellationToken);
    }

    private static void RefuseReserved(IEnumerable<string>? names)
    {
        if (names?.FirstOrDefault(MirrorTopicConfig.IsReserved) is { } reserved)
            throw new ReservedTopicConfigException(reserved);
    }

    /// <summary>
    /// Creates a topic as <see cref="CreateTopicAsync"/> does, with the replicas of each partition as a client chose them (#202): one entry per partition, by
    /// index, the preferred leader first, every entry the same number of distinct broker ids. The partition count and
    /// replication factor follow from it. Without a cluster every replica is this broker, which the caller checks
    /// (<see cref="RoutesTopicCreation"/>); in a cluster the metadata log takes the assignment as it is.
    /// </summary>
    /// <exception cref="InvalidOperationException">The topic exists already.</exception>
    /// <exception cref="TopicNotCreatedException">In a cluster: no controller took the topic now; asking again may.</exception>
    /// <exception cref="InvalidReplicaAssignmentException">In a cluster: the assignment names a broker it does not have.</exception>
    public Task<TopicMetadata> CreateTopicWithReplicaAssignmentAsync(
        string topicName,
        IReadOnlyList<IReadOnlyList<int>> replicaAssignment,
        Dictionary<string, string>? config = null,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ArgumentOutOfRangeException.ThrowIfZero(replicaAssignment.Count);
        RefuseReserved(config?.Keys);
        var partitionCount = replicaAssignment.Count;
        var replicationFactor = checked((short)replicaAssignment[0].Count);
        return _topicCreator is { } creator
            ? creator.CreateTopicAsync(topicName, partitionCount, replicationFactor, config, replicaAssignment, cancellationToken)
            : CreateLocalTopicAsync(topicName, partitionCount, replicationFactor, config, cancellationToken);
    }

    /// <summary>
    /// Refuses a topic as <see cref="CreateTopicAsync"/> or <see cref="CreateTopicWithReplicaAssignmentAsync"/> would,
    /// with the same exceptions, and creates none (#246).
    /// </summary>
    public Task ValidateNewTopicAsync(
        string topicName,
        short replicationFactor,
        IReadOnlyList<IReadOnlyList<int>>? replicaAssignment = null,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (_topicCreator is { } creator)
            return creator.ValidateNewTopicAsync(topicName, replicationFactor, replicaAssignment, cancellationToken);

        return _topics.ContainsKey(topicName)
            ? Task.FromException(new TopicExistsException(topicName))
            : Task.CompletedTask;
    }

    /// <summary>
    /// Whether topics are created through the cluster (<see cref="RouteTopicCreation"/>) rather than here, by a broker
    /// on its own.
    /// </summary>
    public bool RoutesTopicCreation => _topicCreator is not null;

    private async Task<TopicMetadata> CreateLocalTopicAsync(
        string topicName,
        int partitionCount,
        short replicationFactor,
        Dictionary<string, string>? config,
        CancellationToken cancellationToken)
    {

        if (_topics.ContainsKey(topicName))
        {
            throw new TopicExistsException(topicName);
        }

        var topicId = Guid.NewGuid();
        var metadata = new TopicMetadata
        {
            Name = topicName,
            TopicId = topicId,
            PartitionCount = partitionCount,
            ReplicationFactor = replicationFactor,
            Config = config ?? new Dictionary<string, string>(),
            CreatedAt = DateTime.UtcNow
        };

        _topics[topicName] = metadata;
        _topicIdToName[topicId] = topicName;

        // Create partition logs
        for (int i = 0; i < partitionCount; i++)
        {
            var topicPartition = new TopicPartition { Topic = topicName, Partition = i };

            // Never replace a log that already exists. A broker can be holding records for this
            // partition long before anything creates the topic locally: a follower's replication
            // brings the log into being through GetOrCreateLog without ever registering topic
            // metadata, so after that broker is promoted the first client metadata request
            // auto-creates the topic here. Replacing the entry would swap a log holding every
            // replicated record for an empty one — the data is not deleted, just unreachable, and
            // the partition silently comes back empty (#97).
            //
            // And never build one outside the per-partition creation lock: with auto-create, the
            // first produce creates the same log through GetOrCreateLog at the same moment, and two
            // logs opening one segment file fail on the second open instead of one losing the race.
            // GetOrCreateLog takes that lock and reads the configuration from the metadata registered
            // above.
            GetOrCreateLog(topicPartition);
        }

        _metadataPersistence.Save(_topics);
        _topicsChanged.Notify();

        await FireTopicCreatedAsync(metadata, cancellationToken).ConfigureAwait(false);

        return metadata;
    }

    /// <summary>
    /// Completes at the next change of the topics this broker knows — one created, one learned from the metadata log,
    /// one deleted (#214) — or of the partitions this broker holds a log of (#335). Take it before looking at the topics, then await it.
    /// </summary>
    public Task TopicsChanged => _topicsChanged.Next;

    /// <summary>
    /// Get or create a partition log
    /// </summary>
    public IPartitionLog GetOrCreateLog(TopicPartition topicPartition)
    {
        // Fast path: log already exists
        if (_logs.TryGetValue(topicPartition, out var existingLog))
        {
            return existingLog;
        }

        // Slow path: need to create log with per-partition lock to avoid duplicate creation
        var lockObj = _logCreationLocks.GetOrAdd(topicPartition, _ => new object());
        lock (lockObj)
        {
            // Double-check after acquiring lock
            if (_logs.TryGetValue(topicPartition, out existingLog))
            {
                return existingLog;
            }

            var log = CreateLog(topicPartition);
            _logs[topicPartition] = log;
            _topicsChanged.Notify();
            return log;
        }
    }

    // A method of its own for its closure: in GetOrCreateLog the compiler creates that at the top of the method, and every
    // append and read of an open log allocated it.
    private IPartitionLog CreateLog(TopicPartition topicPartition)
    {
        // Asked at every append: the config of a topic changes while its log is open.
        var topic = topicPartition.Topic;
        bool StampsAppendTime() => _topics.TryGetValue(topic, out var current) && TimestampRules.WantsAppendTime(current.Config);

        if (_topics.TryGetValue(topicPartition.Topic, out var metadata) &&
            metadata.CleanupPolicy == CleanupPolicy.Ephemeral)
        {
            var bufferBytes = Configuration.ConfigParser.GetEphemeralBufferBytes(metadata.Config);
            return new EphemeralPartitionLog(topicPartition, bufferBytes, stampsAppendTime: StampsAppendTime);
        }

        var segmentBytes = metadata is null ? SegmentBytes() : ConfigParser.GetSegmentBytes(metadata.Config, SegmentBytes());
        return new PartitionLog(_dataDirectory, topicPartition, _segmentFactory, segmentBytes, LogDirectory, StampsAppendTime);
    }

    /// <summary>
    /// Whether <paramref name="topicPartition"/> cannot be served because its log directory is offline (#162). An
    /// ephemeral partition keeps nothing on disk and is not affected.
    /// </summary>
    public bool IsLogDirOffline(TopicPartition topicPartition)
        => LogDirectory.IsOffline && GetLog(topicPartition) is not EphemeralPartitionLog;

    /// <summary>
    /// Get a partition log if it exists
    /// </summary>
    public IPartitionLog? GetLog(TopicPartition topicPartition)
    {
        _logs.TryGetValue(topicPartition, out var log);
        return log;
    }

    /// <summary>
    /// Append raw Kafka RecordBatch bytes to a specific partition (via channel pipeline)
    /// </summary>
    public ValueTask<long> AppendBatchAsync(
        TopicPartition topicPartition,
        byte[] recordBatch,
        CancellationToken cancellationToken = default)
        => AppendBatchAsync(topicPartition, recordBatch, BatchCrcMode.Recompute, cancellationToken);

    /// <summary>
    /// Append raw Kafka RecordBatch bytes with explicit CRC handling (#85).
    /// </summary>
    public async ValueTask<long> AppendBatchAsync(
        TopicPartition topicPartition,
        byte[] recordBatch,
        BatchCrcMode crcMode,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        RefuseMirror(topicPartition.Topic);

        var request = WriteRequest.Create(topicPartition, recordBatch, 0, recordBatch.Length, crcMode, cancellationToken);

        await _writePipeline.Writer.WriteAsync(request, cancellationToken);

        try
        {
            return await request.CompletionSource.ValueTask;
        }
        finally
        {
            request.ReturnToPool();
        }
    }

    /// <summary>
    /// Append raw Kafka RecordBatch using ReadOnlyMemory for zero-copy scenarios.
    /// Optimized to avoid allocation when memory is backed by an array.
    /// </summary>
    public ValueTask<long> AppendBatchAsync(
        TopicPartition topicPartition,
        ReadOnlyMemory<byte> recordBatch,
        CancellationToken cancellationToken = default)
        => AppendBatchAsync(topicPartition, recordBatch, BatchCrcMode.Recompute, cancellationToken);

    /// <summary>
    /// Append raw Kafka RecordBatch from ReadOnlyMemory with explicit CRC handling (#85).
    /// </summary>
    public ValueTask<long> AppendBatchAsync(
        TopicPartition topicPartition,
        ReadOnlyMemory<byte> recordBatch,
        BatchCrcMode crcMode,
        CancellationToken cancellationToken = default)
    {
        // Try to get underlying array to avoid allocation
        if (System.Runtime.InteropServices.MemoryMarshal.TryGetArray(recordBatch, out var segment))
        {
            if (segment.Offset == 0 && segment.Count == segment.Array!.Length)
            {
                // Memory is backed by exact-fit array - use directly
                return AppendBatchAsync(topicPartition, segment.Array, crcMode, cancellationToken);
            }
            // Array-backed but sliced - use slice overload
            return AppendBatchSliceAsync(topicPartition, segment.Array!, segment.Offset, segment.Count, crcMode, cancellationToken);
        }

        // Not array-backed - must copy (rare case for native memory)
        return AppendBatchAsync(topicPartition, recordBatch.ToArray(), crcMode, cancellationToken);
    }

    /// <summary>
    /// Append a slice of a pooled byte array. Zero-copy - no allocation.
    /// IMPORTANT: The array must remain valid until the returned task completes.
    /// </summary>
    private async ValueTask<long> AppendBatchSliceAsync(
        TopicPartition topicPartition,
        byte[] buffer,
        int offset,
        int length,
        BatchCrcMode crcMode,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        RefuseMirror(topicPartition.Topic);

        // Zero-copy: pass slice directly without copying
        var request = WriteRequest.Create(topicPartition, buffer, offset, length, crcMode, cancellationToken);
        await _writePipeline.Writer.WriteAsync(request, cancellationToken);

        try
        {
            return await request.CompletionSource.ValueTask;
        }
        finally
        {
            request.ReturnToPool();
        }
    }

    /// <summary>
    /// Append directly to partition log, bypassing the channel pipeline.
    /// Use for maximum throughput when caller manages concurrency.
    /// </summary>
    public async ValueTask<long> AppendBatchDirectAsync(
        TopicPartition topicPartition,
        byte[] recordBatch,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        RefuseMirror(topicPartition.Topic);

        var log = GetOrCreateLog(topicPartition);
        return await log.AppendBatchAsync(recordBatch, cancellationToken);
    }

    // Whatever the entry point: a mirror has the offsets of the topic it mirrors, and a record of a client's own would
    // take one of them. The link itself, and a follower, append at a given offset (IPartitionLog.AppendBatchAtOffsetAsync).
    private void RefuseMirror(string topic)
    {
        if (_topics.TryGetValue(topic, out var metadata) && metadata.IsReadOnly)
            throw new TopicReadOnlyException(topic);
    }

    /// <summary>
    /// Read raw RecordBatch bytes from a partition, up to its high watermark
    /// </summary>
    public async ValueTask<List<byte[]>> ReadBatchesAsync(
        TopicPartition topicPartition,
        long startOffset,
        int maxBytes = 1024 * 1024,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        var log = GetLog(topicPartition);
        if (log == null)
        {
            return [];
        }

        return await log.ReadReplicatedBatchesAsync(startOffset, maxBytes, cancellationToken);
    }

    /// <summary>
    /// Read raw RecordBatch bytes from a partition as contiguous memory, up to its high watermark.
    /// More efficient than ReadBatchesAsync for network streaming.
    /// </summary>
    public async ValueTask<(ReadOnlyMemory<byte> Data, List<int> BatchOffsets)> ReadBatchesContiguousAsync(
        TopicPartition topicPartition,
        long startOffset,
        int maxBytes = 1024 * 1024,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        var log = GetLog(topicPartition);
        if (log == null)
        {
            return (ReadOnlyMemory<byte>.Empty, []);
        }

        return await log.ReadReplicatedBatchesContiguousAsync(startOffset, maxBytes, cancellationToken);
    }

    /// <summary>
    /// Contiguous read that keeps the underlying storage lease alive instead of copying it into a
    /// fresh array (#78). The returned data is only valid until the read is disposed — consume it
    /// inside the <c>using</c> scope. See <see cref="ContiguousBatchRead"/>.
    /// </summary>
    public async ValueTask<ContiguousBatchRead> ReadContiguousAsync(
        TopicPartition topicPartition,
        long startOffset,
        int maxBytes = 1024 * 1024,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        var log = GetLog(topicPartition);
        if (log == null)
        {
            return ContiguousBatchRead.Empty;
        }

        return await log.ReadReplicatedAsync(startOffset, maxBytes, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Records that a topic created elsewhere in the cluster exists here, so this broker can answer
    /// for it without inventing one (#118).
    ///
    /// <para><b>Why a broker can hold data for a topic it does not know.</b> Replication creates the
    /// partition log directly through <see cref="GetOrCreateLog"/> and registers no metadata — a
    /// follower therefore serves a partition whose topic <see cref="GetTopicMetadata"/> reports as
    /// unknown. The moment that broker is promoted, a client metadata request takes the auto-create
    /// branch and the topic is conjured from broker defaults: the wrong partition count, the wrong
    /// replication factor, none of the topic's configuration.</para>
    ///
    /// <para><b>What this does and does not claim.</b> It fills in what the controller's assignment
    /// actually proves: the topic exists and has at least this many partitions. The count only ever
    /// grows — a later assignment naming a higher partition raises it, nothing lowers it — because a
    /// broker may be told about its own replicas before it hears about the rest of the topic. It
    /// creates no partition logs; those still appear when replication or a produce needs them. And
    /// it never touches a topic that is already registered locally: a real
    /// <see cref="CreateTopicAsync"/> carries the topic's configuration, this does not.</para>
    /// </summary>
    /// <param name="topicName">The name of the topic.</param>
    /// <param name="topicId">
    /// The cluster-wide topic id if the caller knows it, otherwise <see cref="Guid.Empty"/>. Only a
    /// non-empty id is entered into the id→name map: a fabricated one would answer id lookups with
    /// a topic the rest of the cluster does not recognise under that id.
    /// </param>
    /// <param name="partitionCount">The number of partitions.</param>
    /// <param name="replicationFactor">The number of replicas of each partition.</param>
    /// <param name="config">
    /// The topic's configuration from the metadata log (#214), or null when the caller has none. It is taken when the
    /// topic is new here, or this broker knew it without one; a known configuration is not replaced.
    /// </param>
    public void EnsureTopicMetadata(
        string topicName, Guid topicId, int partitionCount, short replicationFactor, IReadOnlyDictionary<string, string>? config = null)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        if (partitionCount <= 0)
        {
            return;
        }

        var metadata = _topics.AddOrUpdate(
            topicName,
            _ => new TopicMetadata
            {
                Name = topicName,
                TopicId = topicId,
                PartitionCount = partitionCount,
                ReplicationFactor = replicationFactor,
                Config = config is null ? new Dictionary<string, string>() : new Dictionary<string, string>(config),
                CreatedAt = DateTime.UtcNow
            },
            (_, known) =>
            {
                if (partitionCount > known.PartitionCount)
                {
                    known.PartitionCount = partitionCount;
                }

                if (known.Config.Count == 0 && config is { Count: > 0 })
                {
                    known = known with { Config = new Dictionary<string, string>(config) };
                }

                // Late-bind the id. A broker can learn that it hosts a replica before it learns the
                // topic's identity — an older controller does not send the id at all — and without
                // this the first empty id would be permanent, because TopicId is init-only and the
                // entry is never rewritten. An id that is already known is never swapped for a
                // different one: that would leave the id→name map pointing at two topics.
                if (known.TopicId == Guid.Empty && topicId != Guid.Empty)
                {
                    return known with { TopicId = topicId };
                }

                return known;
            });

        if (topicId != Guid.Empty && metadata.TopicId == topicId)
        {
            if (_topicIdToName.TryAdd(topicId, topicName) && _segmentFactory.IsPersistent)
                TopicIdFile.Write(_dataDirectory, topicName, topicId);
        }

        _topicsChanged.Notify();
    }

    /// <summary>
    /// Get topic metadata by name
    /// </summary>
    public TopicMetadata? GetTopicMetadata(string topicName)
    {
        _topics.TryGetValue(topicName, out var metadata);
        return metadata;
    }

    /// <summary>
    /// Get topic metadata by TopicId (UUID)
    /// </summary>
    public TopicMetadata? GetTopicMetadataById(Guid topicId)
    {
        if (_topicIdToName.TryGetValue(topicId, out var topicName))
        {
            return GetTopicMetadata(topicName);
        }
        return null;
    }

    /// <summary>
    /// Resolve TopicId to topic name. Returns null if not found.
    /// </summary>
    public string? ResolveTopicId(Guid topicId)
    {
        // A broker that hosts no replica of the topic knows it from the cluster alone.
        return _topicIdToName.TryGetValue(topicId, out var topicName) ? topicName : _topicCreator?.KnownTopic(topicId)?.Name;
    }

    /// <summary>
    /// Get TopicId for a topic name. Returns Guid.Empty if not found.
    /// </summary>
    public Guid GetTopicId(string topicName)
    {
        if (_topics.TryGetValue(topicName, out var metadata))
        {
            return metadata.TopicId;
        }
        return Guid.Empty;
    }

    /// <summary>
    /// List all topics
    /// </summary>
    public IEnumerable<TopicMetadata> ListTopics()
    {
        return _topics.Values;
    }

    /// <summary>
    /// Returns the partitions of a topic — from the topic metadata when present,
    /// otherwise from the materialized partition logs (topics auto-created via
    /// <see cref="GetOrCreateLog"/> have logs but no metadata entry). Empty when
    /// the topic is unknown.
    /// </summary>
    public IReadOnlyList<int> GetTopicPartitions(string topicName)
    {
        if (_topics.TryGetValue(topicName, out var metadata))
        {
            return [.. Enumerable.Range(0, metadata.PartitionCount)];
        }

        return [.. _logs.Keys
            .Where(tp => tp.Topic == topicName)
            .Select(tp => tp.Partition)
            .OrderBy(p => p)];
    }

    /// <summary>
    /// Changes a topic's configuration — the one way to, whatever the entry point. In a cluster it goes through the
    /// controller into the metadata log (<see cref="RouteTopicConfigChanges"/>), so every broker hosting the topic has
    /// it, and completes once this broker has it (#119); without a cluster it is changed here. Supports both
    /// Kafka-compatible keys (segment.bytes) and human-readable keys (segment); an empty value removes the config.
    /// </summary>
    /// <param name="topicName">Name of the topic to update</param>
    /// <param name="configUpdates">Configuration key-value pairs to update/add</param>
    /// <param name="deleteKeys">Configuration keys to remove (optional)</param>
    /// <param name="cancellationToken">Cancels the wait for the change.</param>
    /// <returns>True if topic was found and updated, false if topic doesn't exist</returns>
    /// <exception cref="TopicConfigNotChangedException">In a cluster: no controller took the change now; asking again may.</exception>
    /// <exception cref="ReservedTopicConfigException">An entry only the broker writes was to be changed (#7).</exception>
    public async Task<bool> UpdateTopicConfigAsync(
        string topicName, Dictionary<string, string> configUpdates, IEnumerable<string>? deleteKeys = null,
        CancellationToken cancellationToken = default)
    {
        // Normalize the incoming config (converts human-readable to Kafka format)
        var normalized = ConfigParser.NormalizeConfig(configUpdates);
        var removed = (deleteKeys ?? []).Concat(normalized.Where(kv => kv.Value.Length == 0).Select(kv => kv.Key)).Distinct().ToList();
        var set = normalized.Where(kv => kv.Value.Length > 0).ToDictionary(kv => kv.Key, kv => kv.Value);

        // An admin tool that writes back all it was told of a topic changes nothing by it.
        var current = KnownTopic(topicName)?.Config;
        foreach (var unchanged in set.Where(kv => MirrorTopicConfig.IsReserved(kv.Key) && current?.GetValueOrDefault(kv.Key) == kv.Value).ToList())
            set.Remove(unchanged.Key);
        RefuseReserved(set.Keys);
        RefuseReserved(removed);

        return await ChangeTopicConfigAsync(topicName, set, removed, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Makes a mirror topic an ordinary one that clients write to (#7). False when the topic is no mirror. Its cluster
    /// link stops writing to it as each broker learns of the change.
    /// </summary>
    /// <exception cref="TopicConfigNotChangedException">In a cluster: no controller took the change now; asking again may.</exception>
    public async Task<bool> StopMirroringAsync(string topicName, CancellationToken cancellationToken = default)
        => KnownTopic(topicName) is { IsMirror: true }
            && await ChangeTopicConfigAsync(
                topicName, new Dictionary<string, string>(), [MirrorTopicConfig.Link, MirrorTopicConfig.Source], cancellationToken).ConfigureAwait(false);

    private async Task<bool> ChangeTopicConfigAsync(
        string topicName, Dictionary<string, string> set, List<string> removed, CancellationToken cancellationToken)
        => _topicConfigWriter is { } writer
            ? await writer.ChangeTopicConfigAsync(topicName, set, removed, cancellationToken).ConfigureAwait(false)
            : ChangeLocalTopicConfig(topicName, set, removed);

    /// <summary>
    /// Gives the topic exactly the configuration the metadata log has for it (#119); called as this broker applies the
    /// log. False when this broker does not know the topic.
    /// </summary>
    public bool ApplyTopicConfig(string topicName, IReadOnlyDictionary<string, string> config)
    {
        if (!_topics.TryGetValue(topicName, out var metadata))
        {
            return false;
        }

        var set = config.Where(kv => !metadata.Config.TryGetValue(kv.Key, out var value) || value != kv.Value)
            .ToDictionary(kv => kv.Key, kv => kv.Value);
        var removed = metadata.Config.Keys.Where(k => !config.ContainsKey(k)).ToList();
        return set.Count == 0 && removed.Count == 0 || ChangeLocalTopicConfig(topicName, set, removed);
    }

    private bool ChangeLocalTopicConfig(string topicName, IReadOnlyDictionary<string, string> set, IReadOnlyList<string> removed)
    {
        if (!_topics.TryGetValue(topicName, out var metadata))
        {
            return false;
        }

        // Snapshot the previous config so hooks see the delta.
        var previous = new Dictionary<string, string>(metadata.Config);

        foreach (var (key, value) in set)
        {
            metadata.Config[key] = value;
        }

        foreach (var key in removed)
        {
            metadata.Config.Remove(key);
        }

        _metadataPersistence.Save(_topics);
        _topicsChanged.Notify();

        FireTopicConfigChanged(metadata, previous);

        return true;
    }

    /// <summary>
    /// Get topic configuration.
    /// </summary>
    /// <param name="topicName">Name of the topic</param>
    /// <returns>Configuration dictionary or null if topic doesn't exist</returns>
    public Dictionary<string, string>? GetTopicConfig(string topicName)
    {
        // The cluster's, for a topic this broker holds no replica of (#299).
        return KnownTopic(topicName) is { } metadata ? new Dictionary<string, string>(metadata.Config) : null;
    }

    /// <summary>
    /// Deletes a topic and its data — the one way to, whatever the entry point. In a cluster it goes through the
    /// controller into the metadata log (<see cref="RouteTopicCreation"/>), so the topic is gone from every broker and
    /// stays gone after a restart, and completes once it is gone from this one; without a cluster it is deleted here.
    /// </summary>
    /// <exception cref="UnknownTopicException">The topic does not exist.</exception>
    /// <exception cref="TopicNotDeletedException">In a cluster: no controller took the deletion now; asking again may.</exception>
    public Task DeleteTopicAsync(string topicName, CancellationToken cancellationToken = default)
    {
        if (_topicCreator is { } creator)
            return creator.DeleteTopicAsync(topicName, cancellationToken);

        return _topics.TryGetValue(topicName, out var metadata)
            ? DeleteLocalTopicAsync(topicName, metadata.TopicId, cancellationToken)
            : Task.FromException(new UnknownTopicException(topicName));
    }

    /// <summary>
    /// Deletes what this broker holds of the topic with this id: its metadata, its logs and their files. False, with
    /// nothing deleted, where what it holds under the name belongs to another topic (<see cref="HoldsAnotherTopic"/>).
    /// </summary>
    public async Task<bool> DeleteLocalTopicAsync(string topicName, Guid topicId, CancellationToken cancellationToken = default)
    {
        if (HoldsAnotherTopic(topicName, topicId))
            return false;

        _topics.TryRemove(topicName, out var metadata);
        _topicIdToName.TryRemove(metadata?.TopicId ?? topicId, out _);

        // Remove all partition logs
        var partitionsToRemove = _logs.Keys.Where(tp => tp.Topic == topicName).ToList();
        foreach (var tp in partitionsToRemove)
        {
            if (_logs.TryRemove(tp, out var log))
            {
                log.Dispose();
            }
        }

        // Delete directory
        var topicDirectory = Path.Combine(_dataDirectory, topicName);
        if (Directory.Exists(topicDirectory))
        {
            foreach (var partitionDirectory in Directory.GetDirectories(topicDirectory, "partition-*"))
                _segmentFactory.DeleteSegments(partitionDirectory);
            Directory.Delete(topicDirectory, recursive: true);
        }

        _metadataPersistence.Save(_topics);

        // Told once the files are gone: a topic of the same name can be created from here on.
        _topicsChanged.Notify();

        if (metadata is not null)
            await FireTopicDeletedAsync(metadata, cancellationToken).ConfigureAwait(false);
        return true;
    }

    /// <summary>
    /// Whether what this broker holds under the topic's name belongs to a topic with another id: one that was deleted
    /// and created again.
    /// </summary>
    /// <remarks>
    /// A broker that starts reads its metadata log from the front, and comes past every topic there ever was. The data
    /// on its disk is the last one's, so the id is kept beside it: without it the deletion of the first topic, read
    /// again, would delete the data of the second.
    /// </remarks>
    public bool HoldsAnotherTopic(string topicName, Guid topicId)
    {
        if (topicId == Guid.Empty)
            return false;

        var held = GetTopicId(topicName);
        if (held == Guid.Empty)
            held = TopicIdFile.Read(_dataDirectory, topicName);
        return held != Guid.Empty && held != topicId;
    }

    /// <summary>Whether the data under the topic's name on this broker is that of the topic with this id.</summary>
    public bool HoldsTopic(string topicName, Guid topicId)
    {
        if (topicId == Guid.Empty)
            return false;

        var held = GetTopicId(topicName);
        return (held != Guid.Empty ? held : TopicIdFile.Read(_dataDirectory, topicName)) == topicId;
    }

    private string PartitionDirectory(TopicPartition tp) => Path.Combine(_dataDirectory, tp.Topic, $"partition-{tp.Partition}");

    /// <summary>Whether this broker has a log of the partition, open or on its disk.</summary>
    public bool HoldsLogOf(TopicPartition tp) =>
        _logs.ContainsKey(tp) || Directory.Exists(PartitionDirectory(tp));

    /// <summary>
    /// Delete a single partition's log data.
    /// </summary>
    public Task DeleteLogAsync(TopicPartition tp, CancellationToken cancellationToken = default)
    {
        if (_logs.TryRemove(tp, out var log))
        {
            log.Dispose();
        }

        // Delete partition directory
        var partitionDirectory = PartitionDirectory(tp);
        if (Directory.Exists(partitionDirectory))
        {
            _segmentFactory.DeleteSegments(partitionDirectory);
            Directory.Delete(partitionDirectory, recursive: true);
        }

        return Task.CompletedTask;
    }

    /// <summary>
    /// The topic as it is known where topics are created: by the cluster, for a broker in one — which may host no
    /// replica of the topic and so have no metadata of its own for it — and here otherwise (#321).
    /// </summary>
    public TopicMetadata? KnownTopic(string topicName)
        => _topicCreator?.KnownTopic(topicName) ?? GetTopicMetadata(topicName);

    /// <summary>
    /// The topics as they are known where topics are created (#299): those of the cluster for a broker in one, where
    /// <see cref="ListTopics"/> has only the topics this broker holds a replica of.
    /// </summary>
    public IReadOnlyCollection<TopicMetadata> KnownTopics() => _topicCreator?.KnownTopics() ?? [.. _topics.Values];

    /// <summary>The topic with this id, as <see cref="KnownTopic(string)"/> finds it by its name.</summary>
    public TopicMetadata? KnownTopic(Guid topicId)
        => _topicCreator?.KnownTopic(topicId) ?? GetTopicMetadataById(topicId);

    /// <summary>
    /// Gives a topic more partitions — the one way to, whatever the entry point (#321). In a cluster it goes through
    /// the controller into the metadata log (<see cref="RouteTopicCreation"/>) and completes once this broker knows
    /// the partitions: added to this broker's log manager alone, no other broker learned of them and they had no
    /// replicas. Without a cluster they are added here.
    /// </summary>
    /// <exception cref="InvalidPartitionsException">The topic is unknown, or has that many partitions already.</exception>
    /// <exception cref="InvalidReplicationFactorException">In a cluster: fewer brokers than the topic's replication factor.</exception>
    /// <exception cref="InvalidReplicaAssignmentException">In a cluster: the assignment does not fit, or names a broker it does not have.</exception>
    /// <exception cref="TopicNotCreatedException">In a cluster: no controller took the change now; asking again may.</exception>
    public Task AddPartitionsAsync(
        string topicName,
        int totalPartitions,
        IReadOnlyList<IReadOnlyList<int>>? replicaAssignment = null,
        CancellationToken cancellationToken = default)
    {
        if (KnownTopic(topicName) is { IsMirror: true })
            throw OfAMirror(topicName);
        return AddAnyPartitionsAsync(topicName, totalPartitions, replicaAssignment, cancellationToken);
    }

    /// <summary>Gives a mirror topic the partitions the topic it mirrors has been given (#7).</summary>
    public Task AddMirrorPartitionsAsync(string topicName, int totalPartitions, CancellationToken cancellationToken = default)
        => AddAnyPartitionsAsync(topicName, totalPartitions, replicaAssignment: null, cancellationToken);

    private static InvalidPartitionsException OfAMirror(string topicName)
        => new($"The topic {topicName} is a mirror topic and has the partitions of the topic it mirrors.");

    private Task AddAnyPartitionsAsync(
        string topicName, int totalPartitions, IReadOnlyList<IReadOnlyList<int>>? replicaAssignment, CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (_topicCreator is { } creator)
            return creator.AddPartitionsAsync(topicName, totalPartitions, replicaAssignment, cancellationToken);

        if (!AddPartitions(topicName, totalPartitions))
            throw NotAnIncrease(topicName, totalPartitions);

        return Task.CompletedTask;
    }

    /// <summary>
    /// Refuses more partitions as <see cref="AddPartitionsAsync"/> would, with the same exceptions, and adds none (#246).
    /// </summary>
    public Task ValidateNewPartitionsAsync(
        string topicName,
        int totalPartitions,
        IReadOnlyList<IReadOnlyList<int>>? replicaAssignment = null,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        if (KnownTopic(topicName) is { IsMirror: true })
            return Task.FromException(OfAMirror(topicName));
        if (_topicCreator is { } creator)
            return creator.ValidateNewPartitionsAsync(topicName, totalPartitions, replicaAssignment, cancellationToken);

        return GetTopicMetadata(topicName) is { } known && totalPartitions > known.PartitionCount
            ? Task.CompletedTask
            : Task.FromException(NotAnIncrease(topicName, totalPartitions));
    }

    private InvalidPartitionsException NotAnIncrease(string topicName, int totalPartitions)
        => new(GetTopicMetadata(topicName) is { } known
            ? $"The topic {topicName} currently has {known.PartitionCount} partition(s); {totalPartitions} would not be an increase."
            : $"The topic {topicName} does not exist.");

    /// <summary>
    /// Add partitions to an existing topic, in this broker's log manager alone: for a broker without a cluster, which
    /// <see cref="AddPartitionsAsync"/> decides.
    /// Returns true if partitions were added, false if the topic doesn't exist.
    /// </summary>
    /// <param name="topicName">The topic to add partitions to</param>
    /// <param name="totalPartitions">The new total number of partitions (must be greater than current count)</param>
    /// <returns>True if successful, false if topic doesn't exist or partition count is not increasing</returns>
    public bool AddPartitions(string topicName, int totalPartitions)
    {
        if (!_topics.TryGetValue(topicName, out var metadata))
        {
            return false;
        }

        if (totalPartitions <= metadata.PartitionCount)
        {
            return false; // Can only increase partition count
        }

        // Create new partition logs
        for (int i = metadata.PartitionCount; i < totalPartitions; i++)
        {
            // Through the creation lock, like CreateTopicAsync: a concurrent produce may be creating it.
            GetOrCreateLog(new TopicPartition { Topic = topicName, Partition = i });
        }

        // Update metadata
        metadata.PartitionCount = totalPartitions;

        _metadataPersistence.Save(_topics);

        return true;
    }

    /// <summary>
    /// Keeps on disk what each partition knows and its records do not tell at once, for the next start of this broker: how
    /// far the replicas are, and what is known of the producers.
    /// </summary>
    public void SavePartitionStates()
    {
        var now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        foreach (var log in _logs.Values)
        {
            log.Producers?.Prune(log.LogStartOffset, now);
            if (log is PartitionLog kept)
            {
                kept.SaveHighWatermark();
                kept.SaveProducers();
            }
        }
    }

    /// <summary>
    /// Delete records in a partition up to the specified offset.
    /// Returns the new log start offset after deletion.
    /// </summary>
    /// <param name="topicPartition">The topic-partition to delete records from</param>
    /// <param name="beforeOffset">Delete all records with offset less than this value. Use -1 to delete all.</param>
    /// <returns>The new log start offset, or null if partition doesn't exist</returns>
    public long? DeleteRecords(TopicPartition topicPartition, long beforeOffset)
    {
        var log = GetLog(topicPartition);
        if (log is not PartitionLog persistentLog)
        {
            return null;
        }

        return persistentLog.DeleteRecordsToOffset(beforeOffset);
    }

    /// <summary>
    /// Background worker that periodically applies retention policy to all partitions
    /// </summary>
    private async Task RetentionWorkerAsync(CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(_retentionCheckInterval, cancellationToken);

                ApplyRetentionPolicy();
                SavePartitionStates();
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch
            {
                // Log error but continue running
            }
        }
    }

    /// <summary>
    /// Apply the retention to all partition logs: the topic's own where it has one, the broker's elsewhere. A topic whose
    /// policy is to be compacted alone keeps its records whatever their age.
    /// </summary>
    /// <returns>Total number of segments deleted across all partitions</returns>
    public int ApplyRetentionPolicy()
    {
        var totalDeleted = 0;
        var ofTheBroker = Retention();
        foreach (var (partition, log) in _logs)
        {
            if (log is not PartitionLog partitionLog || RetentionOf(partition.Topic, ofTheBroker) is not { } policy) continue;
            try
            {
                totalDeleted += partitionLog.ApplyRetentionPolicy(policy);
            }
            catch
            {
                // Log error but continue with other partitions
            }
        }
        return totalDeleted;
    }

    // Null where nothing may be deleted. A log whose topic is not known (yet) is one of those: it may be a compacted one.
    private RetentionPolicy? RetentionOf(string topic, RetentionPolicy ofTheBroker)
    {
        if (!_topics.TryGetValue(topic, out var metadata) || !metadata.CleanupPolicy.HasFlag(CleanupPolicy.Delete))
            return null;

        const long NotSet = long.MinValue;
        var time = ConfigParser.GetRetentionMs(metadata.Config, NotSet);
        return ofTheBroker with
        {
            RetentionMs = time == NotSet ? ofTheBroker.RetentionMs : time,
            RetentionBytes = ConfigParser.GetRetentionBytes(metadata.Config, ofTheBroker.RetentionBytes),
            ClosesExpiredSegment = time != NotSet || ofTheBroker.ClosesExpiredSegment,
        };
    }

    /// <summary>
    /// Background worker that periodically compacts logs for topics with compact cleanup policy
    /// </summary>
    private async Task CompactionWorkerAsync(CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(_compactionCheckInterval, cancellationToken);

                var result = await ApplyCompactionAsync(cancellationToken);
                // Note: In production, we'd log this if result.RecordsRemoved > 0
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch
            {
                // Log error but continue running
            }
        }
    }

    /// <summary>
    /// Apply log compaction to all partitions that have compact cleanup policy
    /// </summary>
    /// <returns>Aggregated compaction result</returns>
    public Task<CompactionResult> ApplyCompactionAsync(CancellationToken cancellationToken = default)
        => ApplyCompactionAsync(which: null, cancellationToken);

    /// <summary>
    /// Apply log compaction to those of these partitions that have compact cleanup policy
    /// </summary>
    /// <param name="which">Picks the partitions; all of them if null.</param>
    /// <param name="cancellationToken">Cancels the compaction.</param>
    /// <returns>Aggregated compaction result</returns>
    public async Task<CompactionResult> ApplyCompactionAsync(Func<TopicPartition, bool>? which, CancellationToken cancellationToken = default)
    {
        var startTime = DateTimeOffset.UtcNow;
        var stopwatch = Stopwatch.StartNew();
        var totalRecordsRemoved = 0L;
        var totalBytesRemoved = 0L;
        var totalSegmentsCompacted = 0;
        var partitionsSkipped = 0;
        var partitionsCompacted = 0;
        var bytesCompactedThisRun = 0L;
        var wasLimitedByMaxBytes = false;

        // Get topics that have compact cleanup policy
        var compactableTopics = _topics.Values
            .Where(t => t.CleanupPolicy.HasFlag(CleanupPolicy.Compact))
            .Select(t => t.Name)
            .ToHashSet();

        if (compactableTopics.Count == 0)
        {
            return new CompactionResult(0, 0, 0)
            {
                StartTime = startTime,
                Duration = stopwatch.Elapsed
            };
        }

        // Compact logs for those topics
        foreach (var (topicPartition, log) in _logs)
        {
            if (!compactableTopics.Contains(topicPartition.Topic) || which?.Invoke(topicPartition) == false)
            {
                continue;
            }

            // Compaction only applies to persistent partition logs
            if (log is not PartitionLog persistentLog) continue;

            // Check MaxCompactionBytes limit
            if (_compactionConfig.MaxCompactionBytes > 0 && bytesCompactedThisRun >= _compactionConfig.MaxCompactionBytes)
            {
                // Hit byte limit for this compaction run, stop processing
                wasLimitedByMaxBytes = true;
                _logger?.LogDebug("Compaction stopped: reached MaxCompactionBytes limit ({BytesCompacted}/{MaxBytes})",
                    bytesCompactedThisRun, _compactionConfig.MaxCompactionBytes);
                break;
            }

            // Check dirty ratio threshold - skip if partition is not dirty enough
            if (persistentLog.DirtyRatio < _compactionConfig.MinCleanableDirtyRatio)
            {
                partitionsSkipped++;
                continue;
            }

            try
            {
                _logger?.LogDebug("Compacting partition {TopicPartition} (dirty ratio: {DirtyRatio:P1})",
                    topicPartition, persistentLog.DirtyRatio);

                var result = await _compactor.CompactAsync(persistentLog, cancellationToken);
                totalRecordsRemoved += result.RecordsRemoved;
                totalBytesRemoved += result.BytesRemoved;
                totalSegmentsCompacted += result.SegmentsCompacted;
                bytesCompactedThisRun += result.BytesRemoved;

                // Reset dirty tracking after successful compaction
                if (result.RecordsRemoved > 0 || result.BytesRemoved > 0)
                {
                    persistentLog.ResetDirtyTracking(result.BytesRemoved);
                    partitionsCompacted++;

                    _logger?.LogDebug("Compacted partition {TopicPartition}: removed {Records} records, {Bytes} bytes",
                        topicPartition, result.RecordsRemoved, result.BytesRemoved);
                }

                _compactionStats[topicPartition] = new PartitionCompactionStats(
                    DateTimeOffset.UtcNow, result.RecordsRemoved, result.BytesRemoved);
            }
            catch (Exception ex)
            {
                _logger?.LogWarning(ex, "Failed to compact partition {TopicPartition}", topicPartition);
            }
        }

        stopwatch.Stop();

        if (partitionsCompacted > 0)
        {
            _logger?.LogInformation(
                "Compaction completed: {PartitionsCompacted} partitions, {RecordsRemoved} records, {BytesRemoved} bytes removed in {Duration:F2}s (skipped {PartitionsSkipped} partitions below threshold)",
                partitionsCompacted, totalRecordsRemoved, totalBytesRemoved, stopwatch.Elapsed.TotalSeconds, partitionsSkipped);
        }

        return new CompactionResult(totalRecordsRemoved, totalBytesRemoved, totalSegmentsCompacted)
        {
            PartitionsCompacted = partitionsCompacted,
            PartitionsSkipped = partitionsSkipped,
            WasLimitedByMaxBytes = wasLimitedByMaxBytes,
            StartTime = startTime,
            Duration = stopwatch.Elapsed
        };
    }

    /// <summary>
    /// Last compaction stats for a partition, or null when it has not been
    /// compacted during this broker's lifetime. (Stats are in-memory only.)
    /// </summary>
    public PartitionCompactionStats? GetCompactionStats(TopicPartition topicPartition)
        => _compactionStats.TryGetValue(topicPartition, out var stats) ? stats : null;

    /// <summary>
    /// Current dirty ratio of a partition (uncompacted fraction), or null when
    /// the partition does not exist or is not a persistent log.
    /// </summary>
    public double? GetDirtyRatio(TopicPartition topicPartition)
        => (GetLog(topicPartition) as PartitionLog)?.DirtyRatio;

    // ───────────────────────────────────────────────────────────────────
    // Topic lifecycle hooks (KIP-1010)
    // ───────────────────────────────────────────────────────────────────

    /// <summary>
    /// Registers a topic-lifecycle hook. Hooks are invoked in registration order
    /// after each successful topic create / config-change / delete. A hook that
    /// throws is logged but never aborts the operation, since the underlying
    /// state has already changed.
    /// </summary>
    public void RegisterTopicHook(ITopicLifecycleHook hook)
    {
        ArgumentNullException.ThrowIfNull(hook);
        _topicHooks.Add(hook);
    }

    private async Task FireTopicCreatedAsync(TopicMetadata metadata, CancellationToken cancellationToken)
    {
        if (_topicHooks.IsEmpty) return;
        var ctx = BuildContext(metadata, previousConfig: null);
        foreach (var hook in _topicHooks)
        {
            try { await hook.OnTopicCreatedAsync(ctx, cancellationToken).ConfigureAwait(false); }
            catch (Exception ex) { _logger?.LogError(ex, "Topic-created hook {Hook} threw for {Topic}", hook.GetType().FullName, LogSanitizer.Sanitize(metadata.Name)); }
        }
    }

    private void FireTopicConfigChanged(TopicMetadata metadata, IReadOnlyDictionary<string, string> previousConfig)
    {
        if (_topicHooks.IsEmpty) return;
        var ctx = BuildContext(metadata, previousConfig);
        foreach (var hook in _topicHooks)
        {
            try { hook.OnTopicConfigChangedAsync(ctx, CancellationToken.None).GetAwaiter().GetResult(); }
            catch (Exception ex) { _logger?.LogError(ex, "Topic-config-changed hook {Hook} threw for {Topic}", hook.GetType().FullName, metadata.Name); }
        }
    }

    private async Task FireTopicDeletedAsync(TopicMetadata metadata, CancellationToken cancellationToken)
    {
        if (_topicHooks.IsEmpty) return;
        var ctx = BuildContext(metadata, previousConfig: null);
        foreach (var hook in _topicHooks)
        {
            try { await hook.OnTopicDeletedAsync(ctx, cancellationToken).ConfigureAwait(false); }
            catch (Exception ex) { _logger?.LogError(ex, "Topic-deleted hook {Hook} threw for {Topic}", hook.GetType().FullName, metadata.Name); }
        }
    }

    private static TopicLifecycleContext BuildContext(TopicMetadata metadata, IReadOnlyDictionary<string, string>? previousConfig) =>
        new(metadata.Name,
            metadata.TopicId,
            metadata.PartitionCount,
            metadata.ReplicationFactor,
            new Dictionary<string, string>(metadata.Config),
            previousConfig);

    /// <summary>Throws once the logs are closed: a reader that waits on <see cref="TopicsChanged"/> is woken then.</summary>
    internal void ThrowIfDisposed() => ObjectDisposedException.ThrowIf(_disposed, this);

    /// <inheritdoc/>
    public void Dispose()
    {
        if (_disposed) return;

        // Signal shutdown
        _shutdownCts.Cancel();

        // Dispose write pipeline (waits for workers)
        _writePipeline.Dispose();

        // Wait for retention task if running
        if (_retentionTask != null)
        {
            try
            {
                _retentionTask.Wait(TimeSpan.FromSeconds(5));
            }
            catch
            {
                // Ignore timeout
            }
        }

        // Wait for compaction task if running
        if (_compactionTask != null)
        {
            try
            {
                _compactionTask.Wait(TimeSpan.FromSeconds(5));
            }
            catch
            {
                // Ignore timeout
            }
        }

        // Dispose partition logs
        foreach (var log in _logs.Values)
        {
            log.Dispose();
        }

        _logs.Clear();
        _topics.Clear();
        _shutdownCts.Dispose();
        _disposed = true;
        _topicsChanged.Notify();
    }
}
