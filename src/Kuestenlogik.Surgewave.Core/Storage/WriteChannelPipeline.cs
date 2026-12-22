using System.Threading.Channels;
using Kuestenlogik.Surgewave.Core.Exceptions;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Pipeline;

namespace Kuestenlogik.Surgewave.Core.Storage;

/// <summary>
/// Channel-based write pipeline that batches writes per partition for optimal throughput.
/// </summary>
internal sealed class WriteChannelPipeline : IDisposable
{
    private readonly Channel<WriteRequest> _writeChannel;
    private readonly Task[] _writerTasks;
    // The thread on which a worker is telling a writer the outcome of its write, by worker; 0 while it is not.
    private readonly int[] _tellingOn;
    // Whether a worker has batches at hand, by worker.
    private readonly bool[] _writing;
    private readonly CancellationTokenSource _shutdownCts;
    private readonly Func<TopicPartition, IPartitionLog> _getOrCreateLog;
    private readonly int _writeBatchSize;

    public WriteChannelPipeline(
        int workerCount,
        int channelCapacity,
        int batchSize,
        Func<TopicPartition, IPartitionLog> getOrCreateLog,
        CancellationTokenSource shutdownCts)
    {
        _writeBatchSize = batchSize;
        _getOrCreateLog = getOrCreateLog;
        _shutdownCts = shutdownCts;

        // Create bounded write channel with backpressure.
        // AllowSynchronousContinuations: when a writer publishes a request and a reader
        // is already waiting, the reader's continuation runs synchronously on the writer's
        // thread — saving a ThreadPool hop (~1-5µs per write). Safe because the reader
        // continuation (AppendBatchAsync) is non-blocking.
        _writeChannel = Channel.CreateBounded<WriteRequest>(new BoundedChannelOptions(channelCapacity)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleReader = false,
            SingleWriter = false,
            AllowSynchronousContinuations = true
        });

        // Start write workers
        _tellingOn = new int[workerCount];
        _writing = new bool[workerCount];
        _writerTasks = Enumerable.Range(0, workerCount)
            .Select(worker => Task.Run(() => WriteWorkerAsync(worker, _shutdownCts.Token)))
            .ToArray();
    }

    public ChannelWriter<WriteRequest> Writer => _writeChannel.Writer;

    /// <summary>
    /// Write worker that batches writes per partition for optimal throughput.
    /// Accumulates requests until batch is full or channel is empty (for low latency when idle).
    /// </summary>
    private async Task WriteWorkerAsync(int worker, CancellationToken cancellationToken)
    {
        // Reuse collections to avoid allocations
        var batch = new Dictionary<TopicPartition, List<WriteRequest>>(16);
        var partitionListPool = new List<List<WriteRequest>>(16);
        var totalInBatch = 0;

        await foreach (var request in _writeChannel.Reader.ReadAllAsync(cancellationToken))
        {
            try
            {
                // Add to batch - reuse list from pool if available
                if (!batch.TryGetValue(request.TopicPartition, out var partitionBatch))
                {
                    partitionBatch = partitionListPool.Count > 0
                        ? partitionListPool[partitionListPool.Count - 1]
                        : new List<WriteRequest>(32);
                    if (partitionListPool.Count > 0)
                        partitionListPool.RemoveAt(partitionListPool.Count - 1);
                    batch[request.TopicPartition] = partitionBatch;
                }

                partitionBatch.Add(request);
                totalInBatch++;

                // Keep batching: read more items without blocking until batch is full
                while (totalInBatch < _writeBatchSize && _writeChannel.Reader.TryRead(out var nextRequest))
                {
                    if (!batch.TryGetValue(nextRequest.TopicPartition, out var nextBatch))
                    {
                        nextBatch = partitionListPool.Count > 0
                            ? partitionListPool[partitionListPool.Count - 1]
                            : new List<WriteRequest>(32);
                        if (partitionListPool.Count > 0)
                            partitionListPool.RemoveAt(partitionListPool.Count - 1);
                        batch[nextRequest.TopicPartition] = nextBatch;
                    }
                    nextBatch.Add(nextRequest);
                    totalInBatch++;
                }

                // Flush when: (1) batch is full, OR (2) no more items immediately available
                if (batch.Count > 0)
                {
                    Volatile.Write(ref _writing[worker], true);
                    await FlushBatchAsync(worker, batch, cancellationToken);
                    Volatile.Write(ref _writing[worker], false);

                    // Return lists to pool for reuse
                    foreach (var list in batch.Values)
                    {
                        list.Clear();
                        if (partitionListPool.Count < 32) // Cap pool size
                            partitionListPool.Add(list);
                    }
                    batch.Clear();
                    totalInBatch = 0;
                }
            }
            catch (Exception ex)
            {
                Tell(worker, request, ex);
            }
        }

        // Flush remaining
        if (batch.Count > 0)
        {
            await FlushBatchAsync(worker, batch, cancellationToken);
        }
    }

    private async Task FlushBatchAsync(
        int worker,
        Dictionary<TopicPartition, List<WriteRequest>> batch,
        CancellationToken cancellationToken)
    {
        // Single-partition batch (the dominant case): flush inline, no Task[] and no fan-out.
        if (batch.Count == 1)
        {
            foreach (var (topicPartition, requests) in batch)
            {
                await FlushPartitionAsync(worker, topicPartition, requests, cancellationToken);
            }

            return;
        }

        // Process partitions in parallel - each partition has its own semaphore lock.
        // A named method instead of a LINQ async lambda: that allocated an iterator, a delegate
        // and a display class capturing this/cancellationToken on every flush (#83).
        var tasks = new Task[batch.Count];
        var i = 0;
        foreach (var (topicPartition, requests) in batch)
        {
            tasks[i++] = FlushPartitionAsync(worker, topicPartition, requests, cancellationToken);
        }

        await Task.WhenAll(tasks);
    }

    private async Task FlushPartitionAsync(
        int worker,
        TopicPartition topicPartition,
        List<WriteRequest> requests,
        CancellationToken cancellationToken)
    {
        try
        {
            var log = _getOrCreateLog(topicPartition);

            // Write each RecordBatch separately within this partition
            foreach (var request in requests)
            {
                try
                {
                    var offset = await log.AppendBatchAsync(
                        request.RecordBatch,
                        request.RecordBatchOffset,
                        request.RecordBatchLength,
                        request.CrcMode,
                        cancellationToken);
                    Tell(worker, request, offset);
                }
                catch (DataCorruptionException dex)
                {
                    // Only this producer's batch is bad. Faulting the whole list would reject the
                    // valid batches queued behind it on the same partition (#85).
                    Tell(worker, request, dex);
                }
            }
        }
        catch (Exception ex)
        {
            // Fatal for the partition (IO, disposed, cancellation) — everything still pending fails.
            foreach (var request in requests)
            {
                Tell(worker, request, ex);
            }
        }
    }

    // The writer goes on within the call that completes its write.
    private void Tell(int worker, WriteRequest request, long offset)
    {
        _tellingOn[worker] = Environment.CurrentManagedThreadId;
        request.CompletionSource.TrySetResult(offset);
        _tellingOn[worker] = 0;
    }

    private void Tell(int worker, WriteRequest request, Exception refusal)
    {
        _tellingOn[worker] = Environment.CurrentManagedThreadId;
        request.CompletionSource.TrySetException(refusal);
        _tellingOn[worker] = 0;
    }

    /// <summary>
    /// Waits for the workers to finish, except those that this very call may hold up. A writer goes on in the worker's
    /// call that tells it the outcome, and when it closes the logs there, that worker waits for it, and so may one
    /// without any batches at hand, which the same call was going to wake next.
    /// </summary>
    public void WaitForCompletion(TimeSpan timeout)
    {
        var thread = Environment.CurrentManagedThreadId;
        var told = _tellingOn.Contains(thread);
        try
        {
            Task.WaitAll(
                [.. _writerTasks.Where((_, worker) => !told || (Volatile.Read(ref _writing[worker]) && _tellingOn[worker] != thread))],
                timeout);
        }
        catch
        {
            // Ignore timeout
        }
    }

    public void Dispose()
    {
        _writeChannel.Writer.Complete();
        WaitForCompletion(TimeSpan.FromSeconds(30));
    }
}
