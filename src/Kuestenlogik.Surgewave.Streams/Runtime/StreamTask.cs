using System.Diagnostics;
using Kuestenlogik.Surgewave.Streams.Changelog;
using Kuestenlogik.Surgewave.Streams.Dlq;
using Kuestenlogik.Surgewave.Streams.ExceptionHandling;
using Kuestenlogik.Surgewave.Streams.Processors;
using Kuestenlogik.Surgewave.Streams.Resilience;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Streams.Runtime;

/// <summary>
/// Represents a task that processes records for a set of partitions.
/// Each StreamTask owns a subset of partitions and their associated state stores.
/// </summary>
internal sealed class StreamTask : IDisposable
{
    private readonly TaskId _taskId;
    private readonly Topology _topology;
    private readonly ProcessorContext _context;
    private readonly ILogger _logger;
    private readonly HashSet<TopicPartition> _partitions;
    private readonly Dictionary<string, IStateStore> _localStores = new();
    private readonly Dictionary<TopicPartition, long> _currentOffsets = new();
    private readonly RateLimiter? _recordRateLimiter;
    private readonly RateLimiter? _byteRateLimiter;
    private readonly DeadLetterQueueWriter? _dlqWriter;
    private readonly StreamsRetryPolicy? _retryPolicy;
    private readonly Dictionary<string, ProcessorNode> _sourceByTopic = new();
    private bool _commitNeeded;
    private long _lastCommitTime;
    private bool _disposed;
    private CheckpointManager? _checkpointManager;

    public TaskId TaskId => _taskId;
    public StreamTaskState State { get; private set; } = StreamTaskState.Created;
    public IReadOnlyCollection<TopicPartition> Partitions => _partitions;
    public IReadOnlyDictionary<TopicPartition, long> CurrentOffsets => _currentOffsets;

    /// <summary>The stores of the task whose changes are written to a topic, to be read from there again.</summary>
    public IEnumerable<IChangelogBacked> ChangelogStores => _localStores.Values.OfType<IChangelogBacked>();

    public StreamTask(
        TaskId taskId,
        IEnumerable<TopicPartition> partitions,
        Topology topology,
        ProcessorContext context,
        ILogger logger)
    {
        _taskId = taskId;
        _partitions = [.. partitions];
        _topology = topology;
        _context = context;
        _logger = logger;
        _lastCommitTime = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

        // Initialize rate limiters from config
        if (context.Config.MaxRecordsPerSecond > 0)
            _recordRateLimiter = new RateLimiter(context.Config.MaxRecordsPerSecond);
        if (context.Config.MaxBytesPerSecond > 0)
            _byteRateLimiter = new RateLimiter(context.Config.MaxBytesPerSecond);

        // Initialize DLQ writer if configured
        if (context.Config.DeadLetterQueue.Enabled && context.Producer is not null)
            _dlqWriter = new DeadLetterQueueWriter(context.Producer, context.Config);

        // Initialize retry policy if configured
        if (context.Config.Retry.Enabled)
            _retryPolicy = new StreamsRetryPolicy(context.Config.Retry);
    }

    /// <summary>
    /// Initializes the task and its state stores.
    /// </summary>
    /// <param name="running">
    /// Another task of the same topology that runs already: the processors are the topology's own, and all of its tasks
    /// use one set of them and of stores.
    /// </param>
    public void Initialize(StreamTask? running = null)
    {
        if (State != StreamTaskState.Created)
            throw new InvalidOperationException($"Cannot initialize task in state {State}");

        _logger.LogDebug("Initializing stream task {TaskId}", _taskId);

        foreach (var source in _topology.Sources)
        {
            // Cache topic → source mapping (avoid reflection per-record)
            var topicProp = source.GetType().GetProperty("TopicPattern");
            if (topicProp?.GetValue(source)?.ToString() is string topicName)
            {
                _sourceByTopic[topicName] = source;
            }
        }

        if (running is not null)
        {
            foreach (var (name, store) in running._localStores)
                _localStores[name] = store;
            State = StreamTaskState.Running;
            return;
        }

        // Create the state stores
        foreach (var supplier in _topology.StateStoreSuppliers)
        {
            var getMethod = supplier.GetType().GetMethod("Get");
            if (getMethod != null)
            {
                var store = (IStateStore)getMethod.Invoke(supplier, null)!;
                _localStores[store.Name] = store;
                _context.RegisterStateStore(store);
            }
        }

        // Initialize all processor nodes
        foreach (var source in _topology.Sources)
        {
            InitializeNode(source);
        }

        // Initialize lifecycle hooks after state stores are ready
        var orchestrator = new ShutdownOrchestrator(_logger, _context.Config.ShutdownTimeout);
        orchestrator.InitializeLifecycles(_topology.Sources, _context);

        State = StreamTaskState.Running;
    }

    /// <summary>Has the task read more partitions, of a topic that came into being after the task say.</summary>
    public void AddPartitions(IEnumerable<TopicPartition> partitions) => _partitions.UnionWith(partitions);

    private void InitializeNode(ProcessorNode node)
    {
        node.Init(_context);
        foreach (var child in node.Children)
        {
            InitializeNode(child);
        }
    }

    /// <summary>
    /// Processes a single record.
    /// </summary>
    public void Process(string topic, int partition, byte[] key, byte[] value, long timestamp, long offset)
    {
        if (State != StreamTaskState.Running)
            return;

        // Fast cached lookup (no reflection)
        if (!_sourceByTopic.TryGetValue(topic, out var sourceNode))
            return;

        _context.Topic = topic;
        _context.Partition = partition;
        _context.Offset = offset;
        _context.Timestamp = timestamp;

        // Rate limiting (global)
        if (_recordRateLimiter != null)
        {
            if (!_recordRateLimiter.TryConsume(1))
            {
                var waitMs = _recordRateLimiter.CalculateWaitTimeMs(1);
                if (waitMs > 0 && waitMs <= _context.Config.MaxRateLimitWaitMs)
                {
                    Thread.Sleep((int)waitMs);
                    _recordRateLimiter.Refill();
                    _recordRateLimiter.TryConsume(1);
                    _context.Metrics.RecordRateLimitThrottle((int)waitMs);
                }
            }
        }

        if (_byteRateLimiter != null)
        {
            var bytes = key.Length + value.Length;
            if (!_byteRateLimiter.TryConsume(bytes))
            {
                var waitMs = _byteRateLimiter.CalculateWaitTimeMs(bytes);
                if (waitMs > 0 && waitMs <= _context.Config.MaxRateLimitWaitMs)
                {
                    Thread.Sleep((int)waitMs);
                    _byteRateLimiter.Refill();
                    _byteRateLimiter.TryConsume(bytes);
                    _context.Metrics.RecordRateLimitThrottle((int)waitMs);
                }
            }
        }

        // Start OTEL activity for tracing
        using var activity = _context.Metrics.StartProcessRecordActivity(
            topic, partition, offset, _context.ApplicationId);
        _context.CurrentActivity = activity;
        var start = Stopwatch.GetTimestamp();

        try
        {
            if (_retryPolicy != null)
            {
                _retryPolicy.Execute(
                    () => sourceNode.Process(key, value, timestamp),
                    _context.Metrics);
            }
            else
            {
                sourceNode.Process(key, value, timestamp);
            }

            _commitNeeded = true;

            _currentOffsets[new TopicPartition(topic, partition)] = offset + 1;

            _context.Metrics.RecordProcessed(key.Length + value.Length);
        }
        catch (Exception ex)
        {
            activity?.SetStatus(ActivityStatusCode.Error, ex.Message);

            var response = _context.Config.ProcessingExceptionHandler.Handle(
                topic, partition, offset, key, value, ex);

            if (response == ProcessingHandlerResponse.Fail)
            {
                throw new ProcessingException(topic, partition, offset, "Processing failed", ex);
            }

            // Skip: write to DLQ if enabled
            if (_dlqWriter != null)
            {
                _dlqWriter.Write(topic, partition, offset, key, value, timestamp, ex);
                _context.Metrics.RecordDlqMessage();
            }

            _context.Metrics.RecordProcessingError();
        }
        finally
        {
            var elapsed = Stopwatch.GetElapsedTime(start);
            _context.Metrics.RecordProcessingLatency(elapsed.TotalMilliseconds);
            _context.CurrentActivity = null;
        }
    }

    /// <summary>
    /// Sets the checkpoint manager for periodic state store snapshots.
    /// </summary>
    public void SetCheckpointManager(CheckpointManager manager)
    {
        _checkpointManager = manager;
    }

    /// <summary>
    /// Performs punctuation for time-based operations.
    /// </summary>
    public void MaybePunctuate(long currentTime)
    {
        _context.MaybeFireStreamTimePunctuations(currentTime);
        _context.MaybeFireWallClockTimePunctuations();
        _context.CleanupCancelledPunctuations();

        // Periodic checkpointing
        _checkpointManager?.MaybeCheckpoint(_localStores.Values);
    }

    /// <summary>
    /// Commits the task if needed.
    /// </summary>
    /// <returns>True if a commit was performed.</returns>
    public bool MaybeCommit(long commitIntervalMs)
    {
        var now = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        if (!_commitNeeded || now - _lastCommitTime < commitIntervalMs)
            return false;

        Commit();
        return true;
    }

    /// <summary>
    /// Forces a commit.
    /// </summary>
    public void Commit()
    {
        if (!_commitNeeded)
            return;

        _logger.LogDebug("Committing stream task {TaskId}", _taskId);

        // Flush state stores
        foreach (var store in _localStores.Values)
        {
            store.Flush();
        }

        // The offsets are committed by the consumer, once what the stores and sinks have written is with the broker.
        _context.Commit();

        _currentOffsets.Clear();
        _commitNeeded = false;
        _lastCommitTime = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
    }

    /// <summary>
    /// Suspends the task.
    /// </summary>
    public void Suspend()
    {
        if (State == StreamTaskState.Running)
        {
            _logger.LogDebug("Suspending stream task {TaskId}", _taskId);
            Commit();
            State = StreamTaskState.Suspended;
        }
    }

    /// <summary>
    /// Resumes the task.
    /// </summary>
    public void Resume()
    {
        if (State == StreamTaskState.Suspended)
        {
            _logger.LogDebug("Resuming stream task {TaskId}", _taskId);
            State = StreamTaskState.Running;
        }
    }

    /// <summary>
    /// Closes the task.
    /// </summary>
    /// <param name="othersRunning">
    /// Whether other tasks of the topology go on, with the processors and stores they share with this one.
    /// </param>
    public void Close(bool othersRunning = false)
    {
        if (State == StreamTaskState.Closed)
            return;

        _logger.LogDebug("Closing stream task {TaskId}", _taskId);

        Commit();

        if (!othersRunning)
        {
            // Use ShutdownOrchestrator for reverse-topological shutdown with lifecycle hooks
            var orchestrator = new ShutdownOrchestrator(_logger, _context.Config.ShutdownTimeout);
            orchestrator.Shutdown(_topology.Sources, _context);

            // Close state stores
            foreach (var store in _localStores.Values)
            {
                store.Close();
            }
        }

        _localStores.Clear();
        _currentOffsets.Clear();
        State = StreamTaskState.Closed;
    }

    public void Dispose()
    {
        if (_disposed)
            return;

        Close();
        _disposed = true;
    }
}

/// <summary>
/// Unique identifier for a stream task.
/// </summary>
internal readonly record struct TaskId(int SubtopologyId, int Partition)
{

    public override string ToString() => $"{SubtopologyId}_{Partition}";
}

/// <summary>
/// Represents a topic-partition pair.
/// </summary>
public readonly record struct TopicPartition(string Topic, int Partition);

/// <summary>
/// State of a stream task.
/// </summary>
internal enum StreamTaskState
{
    Created,
    Running,
    Suspended,
    Closed
}
