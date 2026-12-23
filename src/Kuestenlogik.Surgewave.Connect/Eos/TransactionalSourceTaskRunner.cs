using Kuestenlogik.Surgewave.Client;
using Kuestenlogik.Surgewave.Client.Abstractions;
using Kuestenlogik.Surgewave.Client.Native;
using Kuestenlogik.Surgewave.Client.Native.Operations.Transactions;
using Kuestenlogik.Surgewave.Connect.Dlq;
using Kuestenlogik.Surgewave.Protocol.Native;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Connect.Eos;

/// <summary>
/// Runs a source connector task with exactly-once semantics (EOS).
/// Each batch the task hands out is one transaction: a consumer of committed records gets all of it, once.
/// </summary>
public sealed class TransactionalSourceTaskRunner : ITaskRunner
{
    private bool _disposed;
    private readonly string _connectorName;
    private readonly SourceTask _task;
    private readonly IDictionary<string, string> _config;
    private readonly ConnectWorkerConfig _workerConfig;
    private readonly ILogger _logger;
    private readonly ConnectDlqHandler? _dlqHandler;
    private readonly ISurgewaveClient _surgewaveClient;
    private readonly ConnectWorkerServices _services;
    private readonly string _transactionalId;
    private readonly Dictionary<string, int> _partitionCounts = [];
    private TransactionBuilder? _transaction;
    private int _withoutKey;
    private Task? _runLoop;
    private CancellationTokenSource? _cts;
    private volatile bool _isPaused;
    private readonly SemaphoreSlim _pauseSemaphore = new(1, 1);

    /// <inheritdoc/>
    public int TaskId { get; }

    /// <inheritdoc/>
    public TaskRunnerState State { get; private set; } = TaskRunnerState.Unassigned;

    /// <summary>Creates the runner that writes the records of a source and its offsets in one transaction.</summary>
    public TransactionalSourceTaskRunner(
        string connectorName,
        int taskId,
        SourceTask task,
        IDictionary<string, string> config,
        ConnectWorkerConfig workerConfig,
        ILogger logger,
        ISurgewaveClient surgewaveClient,
        ConnectWorkerServices services, ConnectDlqHandler? dlqHandler = null)
    {
        _connectorName = connectorName;
        TaskId = taskId;
        _task = task;
        _config = config;
        _workerConfig = workerConfig;
        _logger = logger;
        _surgewaveClient = surgewaveClient;
        _services = services;
        _dlqHandler = dlqHandler;

        // Generate unique transactional ID for this task
        _transactionalId = $"{workerConfig.TransactionIdPrefix}-{connectorName}-{taskId}";
    }

    /// <inheritdoc/>
    public Task StartAsync(CancellationToken cancellationToken)
    {
        _cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);

        var context = new TaskContext
        {
            RaiseError = HandleError,
            SchemaRegistry = _services.SchemaRegistry,
            MetricsCollector = _services.MetricsCollector,
            Debugger = _services.Debugger
        };
        _task.Initialize(context);
        _task.Start(_config);

        State = TaskRunnerState.Running;
        _runLoop = RunTransactionalSourceTaskAsync(_cts.Token);

        _logger.LogInformation(
            "Transactional source task {Connector}/{TaskId} started (TxnId: {TxnId})",
            _connectorName, TaskId, _transactionalId);
        return Task.CompletedTask;
    }

    /// <inheritdoc/>
    public async Task StopAsync()
    {
        _logger.LogInformation("Stopping transactional source task {Connector}/{TaskId}", _connectorName, TaskId);

        if (_cts != null)
        {
            await _cts.CancelAsync();
            _cts.Dispose();
        }

        if (_runLoop != null)
        {
            try
            {
                await _runLoop;
            }
            catch (OperationCanceledException)
            {
            }
        }

        _task.Stop();
        _task.Dispose();
        State = TaskRunnerState.Unassigned;

        _logger.LogInformation("Transactional source task {Connector}/{TaskId} stopped", _connectorName, TaskId);
    }

    /// <inheritdoc/>
    public async Task PauseAsync()
    {
        if (_isPaused) return;

        _logger.LogInformation("Pausing transactional source task {Connector}/{TaskId}", _connectorName, TaskId);
        await _pauseSemaphore.WaitAsync();
        _isPaused = true;
        State = TaskRunnerState.Paused;
        _logger.LogInformation("Transactional source task {Connector}/{TaskId} paused", _connectorName, TaskId);
    }

    /// <inheritdoc/>
    public Task ResumeAsync()
    {
        if (!_isPaused) return Task.CompletedTask;

        _logger.LogInformation("Resuming transactional source task {Connector}/{TaskId}", _connectorName, TaskId);
        _isPaused = false;
        State = TaskRunnerState.Running;
        _pauseSemaphore.Release();
        _logger.LogInformation("Transactional source task {Connector}/{TaskId} resumed", _connectorName, TaskId);
        return Task.CompletedTask;
    }

    private async Task CheckPauseAsync(CancellationToken cancellationToken)
    {
        if (_isPaused)
        {
            await _pauseSemaphore.WaitAsync(cancellationToken);
            _pauseSemaphore.Release();
        }
    }

    private async Task RunTransactionalSourceTaskAsync(CancellationToken cancellationToken)
    {
        // Get the native client for transaction support (exposed via ISurgewaveClient interface)
        var nativeClient = _surgewaveClient.NativeClient;
        if (nativeClient == null)
        {
            _logger.LogError(
                "Transactional source task requires Surgewave native client. " +
                "Ensure the client is connected and using Surgewave protocol (not Kafka protocol).");
            State = TaskRunnerState.Failed;
            return;
        }

        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                await CheckPauseAsync(cancellationToken);

                var records = await _task.PollAsync(cancellationToken);
                if (records == null || records.Count == 0)
                {
                    await Task.Delay(100, cancellationToken);
                    continue;
                }

                await WriteBatchAsync(nativeClient, records, cancellationToken);
                await _task.CommitAsync(cancellationToken);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Fatal error in transactional source task {Connector}/{TaskId}", _connectorName, TaskId);
                State = TaskRunnerState.Failed;
                await Task.Delay(5000, cancellationToken);
            }
        }
    }

    // The task hands a batch out once, so one whose transaction fails is written again, in another. Only a dead letter
    // queue lets the task go on without it.
    private async Task WriteBatchAsync(SurgewaveNativeClient client, IReadOnlyList<SourceRecord> records, CancellationToken cancellationToken)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                _transaction ??= await client.Transactions
                    .BeginTransaction(_transactionalId)
                    .WithTimeout(TimeSpan.FromMilliseconds(_workerConfig.TransactionTimeoutMs))
                    .InitAsync(cancellationToken);

                var written = new List<(SourceRecord Record, RecordMetadata Metadata)>(records.Count);
                foreach (var record in records)
                    written.Add((record, await WriteAsync(client, _transaction, record, cancellationToken)));

                var committed = await _transaction.CommitAsync(cancellationToken);
                if (committed != SurgewaveErrorCode.None)
                    throw new InvalidOperationException($"Failed to commit transaction: {committed}");

                _logger.LogDebug("Committed transaction for {Count} records in {Connector}/{TaskId}",
                    records.Count, _connectorName, TaskId);
                foreach (var (record, metadata) in written)
                    _task.CommitRecord(record, metadata);
                return;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                _logger.LogWarning(ex, "Transaction failed for {Connector}/{TaskId} in attempt {Attempt}, aborting",
                    _connectorName, TaskId, attempt);
                await AbortAsync(cancellationToken);

                if (_dlqHandler != null && attempt > _workerConfig.DlqMaxRetries)
                {
                    foreach (var record in records)
                        await _dlqHandler.HandleSourceRecordErrorAsync(record, ex, attempt, cancellationToken);
                    return;
                }

                await Task.Delay(_workerConfig.DlqRetryBackoffMs, cancellationToken);
            }
        }
    }

    private async Task<RecordMetadata> WriteAsync(
        SurgewaveNativeClient client, TransactionBuilder transaction, SourceRecord record, CancellationToken cancellationToken)
    {
        var partition = record.Partition ?? await ChoosePartitionAsync(client, record, cancellationToken);
        var headers = record.Headers is null ? null : new Dictionary<string, byte[]>(record.Headers);
        var offset = await transaction.SendAsync(record.Topic, partition, record.Key, record.Value, headers, cancellationToken);
        return new RecordMetadata { Topic = record.Topic, Partition = partition, Offset = offset, Timestamp = DateTimeOffset.UtcNow };
    }

    private async Task<int> ChoosePartitionAsync(SurgewaveNativeClient client, SourceRecord record, CancellationToken cancellationToken)
    {
        if (!_partitionCounts.TryGetValue(record.Topic, out var count))
        {
            // Asking for an offset creates the topic, if the broker creates topics by itself.
            await client.Messaging.GetEarliestOffsetAsync(record.Topic, 0, cancellationToken);
            count = (await client.Topics.DescribeAsync(record.Topic, cancellationToken)).PartitionCount;
            _partitionCounts[record.Topic] = count;
        }

        return record.Key is { Length: > 0 } key
            ? Partitioner.ByKey.SelectPartition(key, count)
            : (int)((uint)_withoutKey++ % (uint)count);
    }

    private async Task AbortAsync(CancellationToken cancellationToken)
    {
        var transaction = _transaction;
        _transaction = null; // the next one gets an epoch of its own, whatever became of this one
        _partitionCounts.Clear();
        if (transaction is null)
            return;

        try
        {
            var aborted = await transaction.AbortAsync(cancellationToken);
            if (aborted != SurgewaveErrorCode.None)
                _logger.LogWarning("Failed to abort transaction for {TxnId}: {Error}", _transactionalId, aborted);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _logger.LogWarning(ex, "Error aborting transaction for {TxnId}", _transactionalId);
        }
    }

    private void HandleError(Exception ex)
    {
        _logger.LogError(ex, "Task error in {Connector}/{TaskId}", _connectorName, TaskId);
        State = TaskRunnerState.Failed;
    }

    /// <inheritdoc/>
    public void Dispose()
    {
        if (_disposed) return;
        _disposed = true;

        _cts?.Dispose();
        _pauseSemaphore.Dispose();
    }
}
