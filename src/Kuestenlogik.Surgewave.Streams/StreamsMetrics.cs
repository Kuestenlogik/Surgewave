using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using Kuestenlogik.Surgewave.Streams.Monitoring;

namespace Kuestenlogik.Surgewave.Streams;

/// <summary>
/// Metrics for streams processing.
/// Provides both atomic Interlocked counters (backward-compat) and OpenTelemetry Meter/ActivitySource.
/// </summary>
public sealed class StreamsMetrics : IDisposable
{
    private long _processedRecords;
    private long _processedBytes;
    private long _lastProcessedTimestamp;
    private long _deserializationErrors;
    private long _productionErrors;
    private long _processingErrors;
    private long _lateRecords;
    private long _rateLimitThrottles;
    private long _rateLimitWaitTimeMs;
    private long _currentLag;
    private long _dlqMessages;
    private bool _disposed;

    // OpenTelemetry instrumentation
    /// <summary>Meter the numbers are recorded under.</summary>
    public Meter Meter { get; }

    /// <summary>Source the traces are recorded under.</summary>
    public ActivitySource ActivitySource { get; }

    private readonly Counter<long> _otelRecordsProcessed;
    private readonly Counter<long> _otelBytesProcessed;
    private readonly Counter<long> _otelErrors;
    private readonly Counter<long> _otelLateRecords;
    private readonly Counter<long> _otelRateLimitThrottles;
    private readonly Counter<long> _otelDlqMessages;
    private readonly Histogram<double> _otelProcessingLatency;
    private readonly Counter<long> _otelBackpressureDropped;
    private readonly Counter<long> _otelRetries;
    private readonly Counter<long> _otelRetriesExhausted;

    // Per-node and per-store metrics registries
    private readonly ConcurrentDictionary<string, ProcessorNodeMetrics> _nodeMetrics = new();
    private readonly ConcurrentDictionary<string, StateStoreMetrics> _storeMetrics = new();

    private long _backpressureDropped;
    private long _backpressureBufferSize;
    private long _highWatermarkHits;
    private long _lowWatermarkResumes;
    private long _consumerPauses;
    private long _consumerResumes;
    private long _retries;
    private long _retriesExhausted;

    // Interlocked counters (backward-compat)
    /// <summary>Records that were processed.</summary>
    public long ProcessedRecords => _processedRecords;

    /// <summary>Bytes that were processed.</summary>
    public long ProcessedBytes => _processedBytes;

    /// <summary>When a record was processed last, in Unix milliseconds.</summary>
    public long LastProcessedTimestamp => _lastProcessedTimestamp;

    /// <summary>Records that could not be read.</summary>
    public long DeserializationErrors => _deserializationErrors;

    /// <summary>Records that could not be written.</summary>
    public long ProductionErrors => _productionErrors;

    /// <summary>Records that could not be processed.</summary>
    public long ProcessingErrors => _processingErrors;

    /// <summary>Records that came too late for their window.</summary>
    public long LateRecords => _lateRecords;

    /// <summary>How often the rate limit held records back.</summary>
    public long RateLimitThrottles => _rateLimitThrottles;

    /// <summary>How long the rate limit held records back, in milliseconds.</summary>
    public long RateLimitWaitTimeMs => _rateLimitWaitTimeMs;

    /// <summary>Records that have not been read.</summary>
    public long CurrentLag => _currentLag;

    /// <summary>Records written to a dead letter topic.</summary>
    public long DlqMessages => _dlqMessages;

    private long _storesRestored;
    private long _recordsRestored;

    private long _activeStreamThreads;
    private long _uncaughtExceptions;
    private long _threadReplacements;

    /// <summary>Stores that were restored.</summary>
    public long StoresRestored => _storesRestored;

    /// <summary>Records that were read to restore stores.</summary>
    public long RecordsRestored => _recordsRestored;

    /// <summary>Threads that are running.</summary>
    public long ActiveStreamThreads => _activeStreamThreads;

    /// <summary>Exceptions nobody caught.</summary>
    public long UncaughtExceptions => _uncaughtExceptions;

    /// <summary>Threads that were replaced after an exception.</summary>
    public long ThreadReplacements => _threadReplacements;

    /// <summary>Creates the streams metrics.</summary>
    public StreamsMetrics()
    {
        Meter = new Meter("Kuestenlogik.Surgewave.Streams");
        ActivitySource = new ActivitySource("Kuestenlogik.Surgewave.Streams");

        _otelRecordsProcessed = Meter.CreateCounter<long>(
            "surgewave_streams_records_processed_total",
            description: "Total number of records processed");

        _otelBytesProcessed = Meter.CreateCounter<long>(
            "surgewave_streams_bytes_processed_total",
            unit: "By",
            description: "Total bytes processed");

        _otelErrors = Meter.CreateCounter<long>(
            "surgewave_streams_errors_total",
            description: "Total number of processing errors");

        _otelLateRecords = Meter.CreateCounter<long>(
            "surgewave_streams_late_records_total",
            description: "Total number of late records dropped");

        _otelRateLimitThrottles = Meter.CreateCounter<long>(
            "surgewave_streams_rate_limit_throttles_total",
            description: "Total rate limit throttle events");

        _otelDlqMessages = Meter.CreateCounter<long>(
            "surgewave_streams_dlq_messages_total",
            description: "Total messages sent to dead letter queue");

        _otelProcessingLatency = Meter.CreateHistogram<double>(
            "surgewave_streams_processing_latency_ms",
            unit: "ms",
            description: "Record processing latency in milliseconds");

        _otelBackpressureDropped = Meter.CreateCounter<long>(
            "surgewave_streams_backpressure_dropped_total",
            description: "Total records dropped due to backpressure");

        Meter.CreateObservableGauge(
            "surgewave_streams_backpressure_buffer_size",
            () => Interlocked.Read(ref _backpressureBufferSize),
            description: "Current backpressure buffer depth");

        _otelRetries = Meter.CreateCounter<long>(
            "surgewave_streams_retries_total",
            description: "Total retry attempts");

        _otelRetriesExhausted = Meter.CreateCounter<long>(
            "surgewave_streams_retries_exhausted_total",
            description: "Total retry exhaustions");

        Meter.CreateObservableGauge(
            "surgewave_streams_active_threads",
            () => Interlocked.Read(ref _activeStreamThreads),
            description: "Number of active stream threads");

        Meter.CreateObservableGauge(
            "surgewave_streams_stores_restored_total",
            () => Interlocked.Read(ref _storesRestored),
            description: "Total number of state stores restored from changelog");

        Meter.CreateObservableGauge(
            "surgewave_streams_records_restored_total",
            () => Interlocked.Read(ref _recordsRestored),
            description: "Total number of records restored from changelog");
    }

    /// <summary>Counts a processed record.</summary>
    public void RecordProcessed(int bytes)
    {
        Interlocked.Increment(ref _processedRecords);
        Interlocked.Add(ref _processedBytes, bytes);
        // Use Environment.TickCount64 instead of DateTimeOffset.UtcNow (10x faster, monotonic)
        Interlocked.Exchange(ref _lastProcessedTimestamp, Environment.TickCount64);

        _otelRecordsProcessed.Add(1);
        _otelBytesProcessed.Add(bytes);
    }

    /// <summary>Counts a record that could not be read.</summary>
    public void RecordDeserializationError()
    {
        Interlocked.Increment(ref _deserializationErrors);
        _otelErrors.Add(1, new KeyValuePair<string, object?>("error.type", "deserialization"));
    }

    /// <summary>Counts a record that could not be written.</summary>
    public void RecordProductionError()
    {
        Interlocked.Increment(ref _productionErrors);
        _otelErrors.Add(1, new KeyValuePair<string, object?>("error.type", "production"));
    }

    /// <summary>Counts a record that could not be processed.</summary>
    public void RecordProcessingError()
    {
        Interlocked.Increment(ref _processingErrors);
        _otelErrors.Add(1, new KeyValuePair<string, object?>("error.type", "processing"));
    }

    /// <summary>Counts a record that came too late for its window.</summary>
    public void RecordLateRecord()
    {
        Interlocked.Increment(ref _lateRecords);
        _otelLateRecords.Add(1);
    }

    /// <summary>Records how long a record took.</summary>
    public void RecordProcessingLatency(double latencyMs)
    {
        _otelProcessingLatency.Record(latencyMs);
    }

    /// <summary>Counts that the rate limit held a record back.</summary>
    public void RecordRateLimitThrottle(int waitMs)
    {
        Interlocked.Increment(ref _rateLimitThrottles);
        Interlocked.Add(ref _rateLimitWaitTimeMs, waitMs);
        _otelRateLimitThrottles.Add(1);
    }

    /// <summary>Sets how many records have not been read.</summary>
    public void UpdateLag(long lag)
    {
        Interlocked.Exchange(ref _currentLag, lag);
    }

    /// <summary>Counts a record written to a dead letter topic.</summary>
    public void RecordDlqMessage()
    {
        Interlocked.Increment(ref _dlqMessages);
        _otelDlqMessages.Add(1);
    }

    /// <summary>The numbers of a node.</summary>
    public ProcessorNodeMetrics GetOrCreateNodeMetrics(string nodeName)
    {
        return _nodeMetrics.GetOrAdd(nodeName, name => new ProcessorNodeMetrics(Meter, name));
    }

    /// <summary>The numbers of a store.</summary>
    public StateStoreMetrics GetOrCreateStoreMetrics(string storeName, Func<long>? entryCountProvider = null)
    {
        return _storeMetrics.GetOrAdd(storeName, name => new StateStoreMetrics(Meter, name, entryCountProvider));
    }

    /// <summary>The numbers of each node, by its name.</summary>
    public IReadOnlyDictionary<string, ProcessorNodeMetrics> NodeMetrics => _nodeMetrics;

    /// <summary>The numbers of each store, by its name.</summary>
    public IReadOnlyDictionary<string, StateStoreMetrics> StoreMetrics => _storeMetrics;

    /// <summary>Records that were dropped because the buffer was full.</summary>
    public long BackpressureDropped => _backpressureDropped;

    /// <summary>How many records are in the buffer.</summary>
    public long BackpressureBufferSize => _backpressureBufferSize;

    /// <summary>How often the buffer was nearly full.</summary>
    public long HighWatermarkHits => _highWatermarkHits;

    /// <summary>How often the buffer had room again.</summary>
    public long LowWatermarkResumes => _lowWatermarkResumes;

    /// <summary>How often reading was paused.</summary>
    public long ConsumerPauses => _consumerPauses;

    /// <summary>How often reading went on.</summary>
    public long ConsumerResumes => _consumerResumes;

    /// <summary>How often a record was tried again.</summary>
    public long Retries => _retries;

    /// <summary>Records that were given up after the last try.</summary>
    public long RetriesExhausted => _retriesExhausted;

    /// <summary>Counts a dropped record.</summary>
    public void RecordBackpressureDrop()
    {
        Interlocked.Increment(ref _backpressureDropped);
        _otelBackpressureDropped.Add(1);
    }

    /// <summary>Records that the buffer high watermark was reached.</summary>
    public void RecordHighWatermarkHit() => Interlocked.Increment(ref _highWatermarkHits);

    /// <summary>Records that the buffer dropped below the low watermark and consumption can resume.</summary>
    public void RecordLowWatermarkResume() => Interlocked.Increment(ref _lowWatermarkResumes);

    /// <summary>Records that a consumer partition was paused due to backpressure.</summary>
    public void RecordConsumerPause() => Interlocked.Increment(ref _consumerPauses);

    /// <summary>Records that a consumer partition was resumed after backpressure cleared.</summary>
    public void RecordConsumerResume() => Interlocked.Increment(ref _consumerResumes);

    /// <summary>Sets how many records are in the buffer.</summary>
    public void UpdateBackpressureBufferSize(long size)
    {
        Interlocked.Exchange(ref _backpressureBufferSize, size);
    }

    /// <summary>Counts another try.</summary>
    public void RecordRetry()
    {
        Interlocked.Increment(ref _retries);
        _otelRetries.Add(1);
    }

    /// <summary>Counts a record that was given up.</summary>
    public void RecordRetryExhausted()
    {
        Interlocked.Increment(ref _retriesExhausted);
        _otelRetriesExhausted.Add(1);
    }

    /// <summary>Counts a thread that began.</summary>
    public void IncrementActiveThreads() => Interlocked.Increment(ref _activeStreamThreads);

    /// <summary>Counts a thread that ended.</summary>
    public void DecrementActiveThreads() => Interlocked.Decrement(ref _activeStreamThreads);

    /// <summary>Counts an exception nobody caught.</summary>
    public void RecordUncaughtException()
    {
        Interlocked.Increment(ref _uncaughtExceptions);
        _otelErrors.Add(1, new KeyValuePair<string, object?>("error.type", "uncaught"));
    }

    /// <summary>Counts a thread that was replaced.</summary>
    public void RecordThreadReplacement()
    {
        Interlocked.Increment(ref _threadReplacements);
    }

    /// <summary>Counts a store that was restored.</summary>
    public void RecordStoreRestored() => Interlocked.Increment(ref _storesRestored);

    /// <summary>Counts records that were read to restore stores.</summary>
    public void RecordRestoredRecords(long count) => Interlocked.Add(ref _recordsRestored, count);

    /// <summary>
    /// Starts an activity for processing a single record.
    /// </summary>
    public Activity? StartProcessRecordActivity(string topic, int partition, long offset, string applicationId)
    {
        var activity = ActivitySource.StartActivity("surgewave.streams.process_record", ActivityKind.Consumer);
        if (activity != null)
        {
            activity.SetTag("messaging.system", "surgewave");
            activity.SetTag("messaging.destination.name", topic);
            activity.SetTag("messaging.destination.partition.id", partition);
            activity.SetTag("messaging.message.offset", offset);
            activity.SetTag("surgewave.streams.application.id", applicationId);
        }
        return activity;
    }

    /// <summary>
    /// Starts an activity for a processor node.
    /// </summary>
    public Activity? StartProcessorNodeActivity(string nodeName)
    {
        var activity = ActivitySource.StartActivity($"surgewave.streams.node.{nodeName}", ActivityKind.Internal);
        activity?.SetTag("surgewave.streams.node.name", nodeName);
        return activity;
    }

    /// <inheritdoc/>
    public void Dispose()
    {
        if (_disposed)
            return;

        Meter.Dispose();
        ActivitySource.Dispose();
        _disposed = true;
    }
}
