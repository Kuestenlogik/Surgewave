using System.Collections.Concurrent;
using Kuestenlogik.Surgewave.Client;
using Kuestenlogik.Surgewave.Client.Native;
using Kuestenlogik.Surgewave.Client.Native.Operations.Transactions;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Streams.ExceptionHandling;
using Kuestenlogik.Surgewave.Transport;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Streams.Runtime;

/// <summary>
/// Writes what an application produces: the records of its sinks, its changelogs and its dead letters. One producer
/// serves all threads of the application.
///
/// <see cref="Send"/> takes a record and returns at once; <see cref="FlushAsync"/> writes what has been taken, in
/// batches by partition and in order. With <see cref="ProcessingGuarantee.ExactlyOnce"/> everything written between two
/// commits belongs to one transaction, and so do the offsets of the input it came from (#44).
///
/// The broker assigns the timestamps of the records.
/// </summary>
internal sealed class StreamsProducer : IStreamsOutput, IDisposable
{
    /// <summary>Name of the header with a record's number, see <see cref="OutputRecord.Sequence"/>.</summary>
    internal const string SequenceHeader = "surgewave-sequence";

    // From here on the processing loop writes before it takes more.
    private const int MaxBufferedRecords = 10_000;
    private const int MaxBatchRecords = 1_000;
    private const int MaxBatchBytes = 1024 * 1024;

    private static readonly TimeSpan InitialBackoff = TimeSpan.FromMilliseconds(100);
    private static readonly TimeSpan MaxBackoff = TimeSpan.FromSeconds(5);

    private readonly StreamsConfig _config;
    private readonly ILogger _logger;
    private readonly Lock _bufferLock = new();
    private readonly SemaphoreSlim _writing = new(1, 1);
    private readonly ConcurrentDictionary<string, int> _partitionCounts = new();

    private List<OutputRecord> _buffer = [];
    private SurgewaveNativeClient? _client;
    private TransactionBuilder? _transaction;
    private long _lastSequence;
    private volatile bool _discarding;
    private volatile bool _disposed;

    public StreamsProducer(StreamsConfig config, ILogger logger)
    {
        _config = config;
        _logger = logger;

        // One id per instance. Its predecessor's transaction, if a crash left one open, times out.
        TransactionalId = $"{config.TransactionalIdPrefix ?? config.ApplicationId}-{Guid.NewGuid():N}";
    }

    internal string TransactionalId { get; }

    public bool IsTransactional => _config.ProcessingGuarantee == ProcessingGuarantee.ExactlyOnce;

    /// <summary>Whether so much has been taken that it should be written before more is.</summary>
    public bool IsFull
    {
        get
        {
            lock (_bufferLock)
                return _buffer.Count >= MaxBufferedRecords;
        }
    }

    /// <summary>
    /// Takes nothing from now on: the application is driven by hand, without a broker.
    /// </summary>
    public void Discard()
    {
        _discarding = true;
        lock (_bufferLock)
            _buffer.Clear();
    }

    /// <summary>
    /// Takes a record. Without a partition, it goes to the one of its key.
    /// </summary>
    public void Send(OutputRecord record)
    {
        if (_discarding)
            return;
        lock (_bufferLock)
            _buffer.Add(record);
    }

    /// <summary>
    /// Takes a change of a state store. The changes of one key can be in several partitions, as many as the records
    /// they come from, so each carries a number that tells which is the last. The numbers go on after a restart.
    /// </summary>
    public void SendChange(string topic, int partition, byte[] key, byte[] value)
    {
        if (_discarding)
            return;
        lock (_bufferLock)
        {
            _lastSequence = Math.Max(_lastSequence + 1, DateTime.UtcNow.Ticks);
            _buffer.Add(new OutputRecord(topic, partition, key, value, _lastSequence));
        }
    }

    /// <summary>
    /// Writes what has been taken. A broker that cannot be reached is tried again until it can, except in a
    /// transaction, which does not survive the connection.
    /// </summary>
    /// <exception cref="ProductionException">
    /// The broker does not take a record, and <see cref="StreamsConfig.ProductionExceptionHandler"/> wants to fail.
    /// </exception>
    public async Task FlushAsync(CancellationToken cancellationToken)
    {
        await _writing.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            List<OutputRecord> records;
            lock (_bufferLock)
            {
                if (_buffer.Count == 0)
                    return;
                records = _buffer;
                _buffer = [];
            }

            var written = new HashSet<int>();
            try
            {
                await WriteAsync(records, written, cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                // What was not written comes before what has been taken meanwhile.
                if (written.Count < records.Count)
                {
                    lock (_bufferLock)
                        _buffer.InsertRange(0, records.Where((_, i) => !written.Contains(i)));
                }
            }
        }
        finally
        {
            _writing.Release();
        }
    }

    public async Task CommitTransactionAsync(
        IReadOnlyDictionary<TopicPartition, long> offsets, string? memberId, int generation, CancellationToken cancellationToken)
    {
        await _writing.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_transaction is null && offsets.Count == 0)
                return;

            var client = await ConnectAsync(cancellationToken).ConfigureAwait(false);
            var transaction = await EnsureTransactionAsync(client, cancellationToken).ConfigureAwait(false);
            if (offsets.Count > 0)
            {
                await UnlessConcurrentAsync(async () =>
                {
                    var results = await transaction.SendOffsetsToTransactionAsync(
                        _config.ApplicationId,
                        offsets.GroupBy(o => o.Key.Topic).ToDictionary(
                            t => t.Key,
                            t => t.Select(o => (o.Key.Partition, o.Value, (string?)null)).ToList()),
                        memberId, generation, cancellationToken).ConfigureAwait(false);
                    ThrowIfRefused(SurgewaveOpCode.TxnOffsetCommit,
                        results.Values.SelectMany(p => p).Select(p => p.ErrorCode).FirstOrDefault(e => e != SurgewaveErrorCode.None));
                    return true;
                }, cancellationToken).ConfigureAwait(false);
            }

            ThrowIfRefused(SurgewaveOpCode.EndTxn, await transaction.CommitAsync(cancellationToken).ConfigureAwait(false));
            _logger.LogDebug("Committed a transaction with the offsets of {Count} partition(s)", offsets.Count);
        }
        finally
        {
            _writing.Release();
        }
    }

    public async Task AbortAsync(CancellationToken cancellationToken)
    {
        await _writing.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            lock (_bufferLock)
                _buffer.Clear();

            var transaction = _transaction;
            _transaction = null; // the next one starts with an epoch of its own, whatever became of this one
            if (transaction is not null && _client is not null)
                ThrowIfRefused(SurgewaveOpCode.EndTxn, await transaction.AbortAsync(cancellationToken).ConfigureAwait(false));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // Initializing the next transaction aborts it, or its timeout does.
            _logger.LogWarning(ex, "Could not abort the transaction of {TransactionalId}", TransactionalId);
        }
        finally
        {
            _writing.Release();
        }
    }

    private async Task WriteAsync(List<OutputRecord> records, HashSet<int> written, CancellationToken cancellationToken)
    {
        var backoff = InitialBackoff;
        while (written.Count < records.Count)
        {
            OutputRecord? current = null;
            try
            {
                var client = await ConnectAsync(cancellationToken).ConfigureAwait(false);
                foreach (var batch in await ToBatchesAsync(client, records, written, cancellationToken).ConfigureAwait(false))
                {
                    current = records[batch.Records[0]];
                    await WriteAsync(client, batch, records, cancellationToken).ConfigureAwait(false);
                    written.UnionWith(batch.Records);
                }
            }
            catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
            {
                if (ex.BrokerError is not { } refusal)
                {
                    await DisconnectAsync(ex).ConfigureAwait(false);
                }
                else if (!Passes(refusal) && _config.ProductionExceptionHandler.Handle(
                             current?.Topic ?? "", current?.Key, current?.Value, ex) == ProductionHandlerResponse.Fail)
                {
                    throw new ProductionException(
                        current?.Topic ?? "", $"The broker refused a record for topic {current?.Topic}: {ex.Message}", ex);
                }

                // A transaction is over with the first record it does not get. Its input is processed again.
                if (IsTransactional)
                    throw;

                _logger.LogWarning(ex, "Could not write {Count} record(s) to {BootstrapServers}; trying again",
                    records.Count - written.Count, _config.BootstrapServers);
                await Task.Delay(backoff, cancellationToken).ConfigureAwait(false);
                backoff = TimeSpan.FromTicks(Math.Min(backoff.Ticks * 2, MaxBackoff.Ticks));
            }
        }
    }

    // What says nothing about the records: a leader that moves, a coordinator that starts, a transaction that is over.
    private static bool Passes(SurgewaveErrorCode error) => error
        is SurgewaveErrorCode.NotLeader or SurgewaveErrorCode.NotCoordinator or SurgewaveErrorCode.CoordinatorNotAvailable
        or SurgewaveErrorCode.InvalidProducerEpoch or SurgewaveErrorCode.UnknownProducerId or SurgewaveErrorCode.InvalidTxnState
        or SurgewaveErrorCode.TransactionAborted or SurgewaveErrorCode.ConcurrentTransactions or SurgewaveErrorCode.TransactionTimeout;

    private sealed record Batch(string Topic, int Partition, List<int> Records);

    private async Task<List<Batch>> ToBatchesAsync(
        SurgewaveNativeClient client, List<OutputRecord> records, HashSet<int> written, CancellationToken cancellationToken)
    {
        var batches = new List<Batch>();
        var open = new Dictionary<(string Topic, int Partition), (Batch Batch, int Bytes)>();
        for (var i = 0; i < records.Count; i++)
        {
            if (written.Contains(i))
                continue;

            var record = records[i];
            var partition = record.Partition
                ?? Client.Native.Partitioner.ByKey.SelectPartition(
                    record.Key, await PartitionCountAsync(client, record.Topic, cancellationToken).ConfigureAwait(false));

            var size = record.Key.Length + record.Value.Length;
            if (!open.TryGetValue((record.Topic, partition), out var current)
                || current.Batch.Records.Count >= MaxBatchRecords || current.Bytes + size > MaxBatchBytes)
            {
                current = (new Batch(record.Topic, partition, []), 0);
                batches.Add(current.Batch);
            }

            current.Batch.Records.Add(i);
            open[(record.Topic, partition)] = (current.Batch, current.Bytes + size);
        }

        return batches;
    }

    private async Task WriteAsync(SurgewaveNativeClient client, Batch batch, List<OutputRecord> records, CancellationToken cancellationToken)
    {
        var messages = batch.Records.ConvertAll(i =>
        {
            var record = records[i];
            return (record.Key is { Length: > 0 } key ? key : null, record.Value, HeadersOf(record));
        });

        if (!IsTransactional)
        {
            await client.Messaging.SendBatchAsync(batch.Topic, batch.Partition, messages, cancellationToken).ConfigureAwait(false);
            return;
        }

        var transaction = await EnsureTransactionAsync(client, cancellationToken).ConfigureAwait(false);
        await UnlessConcurrentAsync(
            () => transaction.SendBatchAsync(batch.Topic, batch.Partition, messages, cancellationToken),
            cancellationToken).ConfigureAwait(false);
    }

    private static IReadOnlyDictionary<string, byte[]>? HeadersOf(OutputRecord record) =>
        record.Sequence is { } sequence
            ? new Dictionary<string, byte[]> { [SequenceHeader] = BitConverter.GetBytes(sequence) }
            : null;

    private async Task<int> PartitionCountAsync(SurgewaveNativeClient client, string topic, CancellationToken cancellationToken)
    {
        if (_partitionCounts.TryGetValue(topic, out var known))
            return known;

        // Asking for an offset creates the topic, if the broker creates topics by itself.
        await client.Messaging.GetEarliestOffsetAsync(topic, 0, cancellationToken).ConfigureAwait(false);
        var description = await client.Topics.DescribeAsync(topic, cancellationToken).ConfigureAwait(false);
        return _partitionCounts[topic] = description.PartitionCount;
    }

    private async Task<TransactionBuilder> EnsureTransactionAsync(SurgewaveNativeClient client, CancellationToken cancellationToken)
    {
        if (_transaction is not null)
            return _transaction;

        // Longer than the time between two commits, or every transaction would time out before its commit.
        var timeout = TimeSpan.FromMilliseconds(Math.Max(_config.TransactionTimeoutMs, Math.Min(int.MaxValue, 2 * _config.CommitIntervalMs)));
        return _transaction = await UnlessConcurrentAsync(
            () => client.Transactions.BeginTransaction(TransactionalId).WithTimeout(timeout).InitAsync(cancellationToken),
            cancellationToken).ConfigureAwait(false);
    }

    // The broker answers a commit when the outcome is decided, and refuses the next transaction until it is written
    // everywhere.
    private static async Task<T> UnlessConcurrentAsync<T>(Func<Task<T>> request, CancellationToken cancellationToken)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                return await request().ConfigureAwait(false);
            }
            catch (Exception ex) when (attempt < 100 && ex.BrokerError == SurgewaveErrorCode.ConcurrentTransactions)
            {
                await Task.Delay(50, cancellationToken).ConfigureAwait(false);
            }
        }
    }

    private static void ThrowIfRefused(SurgewaveOpCode request, SurgewaveErrorCode answer)
    {
        if (answer != SurgewaveErrorCode.None)
            throw new ProtocolException(request, answer);
    }

    private async Task<SurgewaveNativeClient> ConnectAsync(CancellationToken cancellationToken)
    {
        if (_client is { } connected)
            return connected;
        ObjectDisposedException.ThrowIf(_disposed, this);

        var candidate = new SurgewaveNativeClient(_config.BootstrapServers, SurgewaveTransportType.Auto);
        try
        {
            await candidate.ConnectAsync(cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            await candidate.DisposeAsync().ConfigureAwait(false);
            throw;
        }

        _logger.LogInformation("StreamsProducer connected to {BootstrapServers} (native protocol)", _config.BootstrapServers);
        return _client = candidate;
    }

    private async Task DisconnectAsync(Exception why)
    {
        if (_client is not { } client)
            return;

        _logger.LogWarning(why, "StreamsProducer lost the connection to {BootstrapServers}", _config.BootstrapServers);
        _client = null;
        _transaction = null;
        _partitionCounts.Clear();
        try
        {
            await client.DisposeAsync().ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            _logger.LogDebug(ex, "Error disposing StreamsProducer native client");
        }
    }

    public void Dispose()
    {
        if (_disposed)
            return;
        _disposed = true;

        var left = _buffer.Count;
        if (left > 0)
            _logger.LogWarning("{Count} record(s) were not written; what they came from is processed again", left);

        try
        {
            _client?.DisposeAsync().AsTask().GetAwaiter().GetResult();
        }
        catch (Exception ex)
        {
            _logger.LogDebug(ex, "Error disposing StreamsProducer native client");
        }

        _writing.Dispose();
    }
}

/// <summary>A record on its way to the broker.</summary>
/// <param name="Topic">The topic to write to.</param>
/// <param name="Partition">The partition; null for the one of the key.</param>
/// <param name="Key">The key; empty for none.</param>
/// <param name="Value">The value; empty for a tombstone.</param>
/// <param name="Sequence">The number of a change, see <see cref="StreamsProducer.SendChange"/>.</param>
internal readonly record struct OutputRecord(string Topic, int? Partition, byte[] Key, byte[] Value, long? Sequence = null);

/// <summary>
/// Represents a record to be produced.
/// </summary>
public readonly record struct ProducerRecord(
    string Topic,
    int Partition,
    byte[] Key,
    byte[] Value,
    long Timestamp = 0);

/// <summary>
/// Metadata about a produced record.
/// </summary>
public readonly record struct RecordMetadata(
    string Topic,
    int Partition,
    long Offset);
