using System.Buffers;
using System.Collections.Concurrent;
using System.Threading.Channels;

namespace Kuestenlogik.Surgewave.Client.Native.Operations.Performance;

/// <summary>
/// Auto-batching producer that uses Channels for high-throughput message producing.
/// Optimized with pipelining, pooling, and lock-free operations.
/// </summary>
public sealed class SurgewaveBatchingProducer : IAsyncDisposable
{
    private readonly SurgewaveNativeClient _client;
    private readonly string _topic;
    private readonly int _partition;
    private readonly int _maxBatchSize;
    private readonly int _maxBatchBytes;
    private readonly long _lingerTicks;
    private readonly int _maxInFlight;
    private readonly TimeProvider _timeProvider;
    private readonly Channel<ProduceRequest> _channel;
    private readonly Task _batcherTask;

    // Of the records nobody waits for: the first failure since the last flush, which reports it.
    private Exception? _unreported;

    // Pooled batch lists to avoid allocations
    private readonly Channel<List<ProduceRequest>> _batchPool;

    // In-flight batch tracking for pipelining
    private readonly SemaphoreSlim _inFlightSemaphore;
    private readonly ConcurrentDictionary<Task, byte> _inFlight = new();

    /// <summary>Creates a producer that gathers records for one partition and sends them in batches.</summary>
    public SurgewaveBatchingProducer(
        SurgewaveNativeClient client,
        string topic,
        int partition,
        int maxBatchSize = 1000,
        int maxBatchBytes = 1024 * 1024,
        TimeSpan? lingerTime = null,
        int maxInFlight = 5,
        TimeProvider? timeProvider = null)
    {
        _client = client;
        _topic = topic;
        _partition = partition;
        _maxBatchSize = maxBatchSize;
        _maxBatchBytes = maxBatchBytes;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _lingerTicks = (long)((lingerTime ?? TimeSpan.FromMilliseconds(5)).TotalSeconds * _timeProvider.TimestampFrequency);
        _maxInFlight = maxInFlight;

        _channel = Channel.CreateBounded<ProduceRequest>(new BoundedChannelOptions(maxBatchSize * 10)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleReader = true,
            SingleWriter = false
        });

        // Pre-allocate batch list pool
        _batchPool = Channel.CreateBounded<List<ProduceRequest>>(maxInFlight * 2);
        for (int i = 0; i < maxInFlight * 2; i++)
        {
            _batchPool.Writer.TryWrite(new List<ProduceRequest>(maxBatchSize));
        }

        _inFlightSemaphore = new SemaphoreSlim(maxInFlight, maxInFlight);

        _batcherTask = Task.Run(BatcherLoopAsync);
    }

    /// <summary>
    /// Produce a message with automatic batching. Returns immediately after queueing. Whether it was written says the next
    /// <see cref="FlushAsync"/>.
    /// </summary>
    public ValueTask ProduceAsync(byte[]? key, byte[] value, CancellationToken cancellationToken = default)
        => ProduceAsync(key, value, null, cancellationToken);

    /// <summary>
    /// Produce a message (with headers) with automatic batching. Returns immediately after queueing.
    /// </summary>
    public ValueTask ProduceAsync(byte[]? key, byte[] value, IReadOnlyDictionary<string, byte[]>? headers, CancellationToken cancellationToken = default)
    {
        var request = new ProduceRequest(key, value, headers, null);
        return _channel.Writer.WriteAsync(request, cancellationToken);
    }

    /// <summary>
    /// Produce a message and wait for acknowledgment.
    /// </summary>
    public Task<long> ProduceAndWaitAsync(byte[]? key, byte[] value, CancellationToken cancellationToken = default)
        => ProduceAndWaitAsync(key, value, null, cancellationToken);

    /// <summary>
    /// Produce a message (with headers) and wait for acknowledgment; returns the assigned offset.
    /// </summary>
    public async Task<long> ProduceAndWaitAsync(byte[]? key, byte[] value, IReadOnlyDictionary<string, byte[]>? headers, CancellationToken cancellationToken = default)
    {
        var tcs = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        var request = new ProduceRequest(key, value, headers, tcs);
        await _channel.Writer.WriteAsync(request, cancellationToken);
        return await tcs.Task;
    }

    /// <summary>
    /// Sends the messages that wait, and returns once the broker has answered for them and for those already on their way.
    /// </summary>
    /// <exception cref="SurgewaveClientException">A message given to <see cref="ProduceAsync(byte[], byte[], CancellationToken)"/> since the last flush was not written.</exception>
    public async Task FlushAsync(CancellationToken cancellationToken = default)
    {
        var tcs = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        var flushRequest = new ProduceRequest(null, [], null, tcs, true);
        await _channel.Writer.WriteAsync(flushRequest, cancellationToken);
        await tcs.Task.WaitAsync(cancellationToken);
    }

    private async Task BatcherLoopAsync()
    {
        // Get first batch from pool
        var batch = await GetBatchFromPoolAsync();
        var batchBytes = 0;
        var lingerDeadline = long.MaxValue;

        while (true)
        {
            // Try to read without blocking first (hot path)
            while (_channel.Reader.TryRead(out var request))
            {
                if (request.IsFlush)
                {
                    if (batch.Count > 0)
                    {
                        await SendBatchPipelinedAsync(batch);
                        batch = await GetBatchFromPoolAsync();
                        batchBytes = 0;
                        lingerDeadline = long.MaxValue;
                    }
                    _ = AnswerFlushAsync(request.Completion!, [.. _inFlight.Keys]);
                    continue;
                }

                if (batch.Count == 0)
                {
                    // Start linger timer on first message
                    lingerDeadline = _timeProvider.GetTimestamp() + _lingerTicks;
                }

                batch.Add(request);
                batchBytes += (request.Key?.Length ?? 0) + request.Value.Length;

                // Check batch limits
                if (batch.Count >= _maxBatchSize || batchBytes >= _maxBatchBytes)
                {
                    await SendBatchPipelinedAsync(batch);
                    batch = await GetBatchFromPoolAsync();
                    batchBytes = 0;
                    lingerDeadline = long.MaxValue;
                }
            }

            // Check linger timeout
            if (batch.Count > 0)
            {
                var now = _timeProvider.GetTimestamp();
                if (now >= lingerDeadline)
                {
                    await SendBatchPipelinedAsync(batch);
                    batch = await GetBatchFromPoolAsync();
                    batchBytes = 0;
                    lingerDeadline = long.MaxValue;
                    continue;
                }

                // Wait with remaining linger time
                var remainingTicks = lingerDeadline - now;
                var remainingMs = (int)(remainingTicks * 1000 / _timeProvider.TimestampFrequency);
                if (remainingMs > 0)
                {
                    using var linger = new CancellationTokenSource(remainingMs);
                    try
                    {
                        // Nothing more comes: what waits is sent below.
                        if (!await _channel.Reader.WaitToReadAsync(linger.Token))
                            break;
                    }
                    catch (OperationCanceledException)
                    {
                        // Linger timeout
                    }
                }
            }
            else
            {
                // No messages, wait indefinitely
                if (!await _channel.Reader.WaitToReadAsync())
                    break;
            }
        }

        if (batch.Count > 0)
            await SendBatchPipelinedAsync(batch);
        await Task.WhenAll(_inFlight.Keys);
    }

    /// <summary>Answers a flush once these batches are through, whatever is sent meanwhile.</summary>
    private async Task AnswerFlushAsync(TaskCompletionSource<long> flush, Task[] sent)
    {
        await Task.WhenAll(sent);
        if (Interlocked.Exchange(ref _unreported, null) is { } failure)
            flush.TrySetException(failure);
        else
            flush.TrySetResult(0);
    }

    private async ValueTask<List<ProduceRequest>> GetBatchFromPoolAsync()
    {
        if (_batchPool.Reader.TryRead(out var batch))
        {
            batch.Clear();
            return batch;
        }
        // Pool exhausted, create new (shouldn't happen often with pipelining)
        return new List<ProduceRequest>(_maxBatchSize);
    }

    private void ReturnBatchToPool(List<ProduceRequest> batch)
    {
        batch.Clear();
        _batchPool.Writer.TryWrite(batch);
    }

    private async Task SendBatchPipelinedAsync(List<ProduceRequest> batch)
    {
        // Wait for in-flight slot
        await _inFlightSemaphore.WaitAsync();

        var sending = SendBatchWithCompletionAsync(batch);
        _inFlight.TryAdd(sending, 0);
        _ = sending.ContinueWith(done => _inFlight.TryRemove(done, out _), CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
    }

    private async Task SendBatchWithCompletionAsync(List<ProduceRequest> batch)
    {
        try
        {
            await SendBatchDirectAsync(batch);
        }
        catch (Exception ex)
        {
            // Those that wait for their record have it from there.
            if (batch.Exists(request => request.Completion is null))
                Interlocked.CompareExchange(ref _unreported, ex, null);
        }
        finally
        {
            ReturnBatchToPool(batch);
            _inFlightSemaphore.Release();
        }
    }

    private async Task SendBatchDirectAsync(List<ProduceRequest> batch)
    {
        // Rent array from pool to avoid per-batch allocation
        var messages = ArrayPool<(byte[]? Key, byte[] Value, IReadOnlyDictionary<string, byte[]>? Headers)>.Shared.Rent(batch.Count);
        try
        {
            // Build message array using rented buffer
            for (int i = 0; i < batch.Count; i++)
            {
                messages[i] = (batch[i].Key, batch[i].Value, batch[i].Headers);
            }

            // Use ArraySegment to pass only the valid portion (IReadOnlyList<T>)
            var baseOffset = await _client.Messaging.SendBatchAsync(_topic, _partition,
                new ArraySegment<(byte[]?, byte[], IReadOnlyDictionary<string, byte[]>?)>(messages, 0, batch.Count));

            // Signal completion to all requests
            for (int i = 0; i < batch.Count; i++)
            {
                batch[i].Completion?.TrySetResult(baseOffset + i);
            }
        }
        catch (Exception ex)
        {
            foreach (var req in batch)
            {
                req.Completion?.TrySetException(ex);
            }
            throw;
        }
        finally
        {
            // Return array to pool
            ArrayPool<(byte[]? Key, byte[] Value, IReadOnlyDictionary<string, byte[]>? Headers)>.Shared.Return(messages, clearArray: true);
        }
    }

    private int _disposedOnce;

    /// <summary>
    /// Sends the messages that wait, and returns once the broker has answered for all of them. It does not say whether one
    /// was refused: call <see cref="FlushAsync"/> before.
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposedOnce, 1) != 0)
            return;

        _channel.Writer.Complete();
        await _batcherTask;
        _inFlightSemaphore.Dispose();
    }

    private readonly record struct ProduceRequest(
        byte[]? Key,
        byte[] Value,
        IReadOnlyDictionary<string, byte[]>? Headers,
        TaskCompletionSource<long>? Completion,
        bool IsFlush = false);
}
