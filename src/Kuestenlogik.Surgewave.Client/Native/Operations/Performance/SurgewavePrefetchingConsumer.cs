using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using System.Threading.Channels;
using Kuestenlogik.Surgewave.Protocol.Native;

namespace Kuestenlogik.Surgewave.Client.Native.Operations.Performance;

/// <summary>
/// High-performance prefetching consumer that fetches messages in the background.
/// Uses batch-based buffering with Channel for lock-free batch passing between fetcher and consumer.
/// Designed to match or exceed librdkafka consumer performance.
/// </summary>
/// <remarks>
/// When the connection to the broker ends, the consumer ends with it (#289): what was fetched before is handed out,
/// and the call after that fails with the <see cref="IOException"/> the connection ended with. The fetcher used to
/// swallow every failure and ask again every 100 ms, on a connection nothing would be answered on any more, and a
/// caller of <see cref="ConsumeAsync"/> waited for a message with no end.
/// <para>
/// A fetch the broker refuses ends it the same way (#301): at once if asking again would be refused again, such as a
/// topic that does not exist, and after <see cref="RetryFor"/> of failures in a row if it might not be.
/// </para>
/// </remarks>
public sealed class SurgewavePrefetchingConsumer : IAsyncDisposable
{
    /// <summary>For how long failures that may pass, such as a partition without a leader, are asked again on.</summary>
    public static readonly TimeSpan RetryFor = TimeSpan.FromSeconds(30);

    private static readonly TimeSpan FirstRetryDelay = TimeSpan.FromMilliseconds(100);
    private static readonly TimeSpan LongestRetryDelay = TimeSpan.FromSeconds(2);

    private readonly TimeSpan _retryFor;
    private readonly SurgewaveNativeClient _client;
    private readonly string _topic;
    private readonly int _partition;
    private readonly int _maxBytesPerFetch;
    private readonly Channel<ReceiveResult> _batchChannel;
    private readonly Task _fetcherTask;
    private readonly CancellationTokenSource _cts = new();
    private long _nextFetchOffset;
    private long _highWatermark;
    private volatile bool _endOfPartition;
    private volatile bool _ended;
    private volatile Exception? _failure;
    private TaskCompletionSource _progress = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private volatile int _bufferedBatches;

    // Current batch state - only touched by consumer thread
    private ReceiveResult? _currentBatch;
    private int _currentIndex;

    /// <summary>Creates a consumer that fetches one partition ahead, from the given offset on.</summary>
    public SurgewavePrefetchingConsumer(
        SurgewaveNativeClient client,
        string topic,
        int partition,
        long startOffset = 0,
        int prefetchCount = 50000,
        int maxBytesPerFetch = 1024 * 1024)
        : this(client, topic, partition, startOffset, prefetchCount, maxBytesPerFetch, RetryFor)
    {
    }

    internal SurgewavePrefetchingConsumer(
        SurgewaveNativeClient client,
        string topic,
        int partition,
        long startOffset,
        int prefetchCount,
        int maxBytesPerFetch,
        TimeSpan retryFor)
    {
        _retryFor = retryFor;
        _client = client;
        _topic = topic;
        _partition = partition;
        _nextFetchOffset = startOffset;
        _maxBytesPerFetch = maxBytesPerFetch;

        // Buffer batches (not individual messages) - much lower overhead
        // Each batch contains ~10K messages with 1MB fetch, so 10 batches = ~100K messages
        var batchBufferSize = Math.Max(10, prefetchCount / 10000);
        _batchChannel = Channel.CreateBounded<ReceiveResult>(new BoundedChannelOptions(batchBufferSize)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleReader = true,
            SingleWriter = true,
            AllowSynchronousContinuations = true
        });

        _fetcherTask = Task.Run(FetcherLoopAsync);
    }

    /// <summary>The offset after the last record that consumers may read, as of the last fetch.</summary>
    public long HighWatermark => Volatile.Read(ref _highWatermark);

    /// <summary>Whether the last fetch reached the end of the partition.</summary>
    public bool EndOfPartition => _endOfPartition;

    /// <summary>The batches that are fetched but not consumed.</summary>
    public int BufferedBatches => _bufferedBatches;

    /// <summary>
    /// Consume a single message. Returns null if no message available.
    /// Ultra-fast hot path - just array index increment.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public ReceivedMessage? Consume()
    {
        // Hot path: return next message from current batch
        if (_currentBatch != null && _currentIndex < _currentBatch.Messages.Count)
        {
            return _currentBatch.Messages[_currentIndex++];
        }

        // Need new batch - try without blocking
        return TryGetNextBatchMessage();
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private ReceivedMessage? TryGetNextBatchMessage()
    {
        // Try to get a new batch without blocking
        if (_batchChannel.Reader.TryRead(out var batch))
        {
            Interlocked.Decrement(ref _bufferedBatches);
            _currentBatch = batch;
            _currentIndex = 0;

            if (batch.Messages.Count > 0)
            {
                return batch.Messages[_currentIndex++];
            }
        }

        _currentBatch = null;
        ThrowIfTheConnectionEnded();
        return null;
    }

    // Nothing buffered and nothing to come: said with what the connection ended with, not with "no message".
    private void ThrowIfTheConnectionEnded()
    {
        if (_batchChannel.Reader.Completion.IsFaulted)
            _batchChannel.Reader.Completion.GetAwaiter().GetResult();
    }

    /// <summary>
    /// Consume a single message asynchronously.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public ValueTask<ReceivedMessage?> ConsumeAsync(CancellationToken cancellationToken = default)
    {
        // Hot path: return next message from current batch
        if (_currentBatch != null && _currentIndex < _currentBatch.Messages.Count)
        {
            return new ValueTask<ReceivedMessage?>(_currentBatch.Messages[_currentIndex++]);
        }

        return ConsumeSlowPathAsync(cancellationToken);
    }

    private async ValueTask<ReceivedMessage?> ConsumeSlowPathAsync(CancellationToken cancellationToken)
    {
        // Try sync path first
        var msg = TryGetNextBatchMessage();
        if (msg != null) return msg;

        // Wait for new batch
        try
        {
            if (await _batchChannel.Reader.WaitToReadAsync(cancellationToken))
            {
                if (_batchChannel.Reader.TryRead(out var batch))
                {
                    Interlocked.Decrement(ref _bufferedBatches);
                    _currentBatch = batch;
                    _currentIndex = 0;

                    if (batch.Messages.Count > 0)
                    {
                        return batch.Messages[_currentIndex++];
                    }
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Expected on cancellation
        }
        catch (ChannelClosedException)
        {
            // Channel completed
        }

        return null;
    }

    /// <summary>
    /// Consume a batch of messages at once for maximum throughput.
    /// Returns the messages directly from internal buffer - avoid per-message overhead.
    /// </summary>
    public ReceiveResult? ConsumeBatch()
    {
        // First exhaust current batch
        if (_currentBatch != null)
        {
            var batch = _currentBatch;
            _currentBatch = null;
            _currentIndex = 0;
            return batch;
        }

        // Get new batch
        if (_batchChannel.Reader.TryRead(out var newBatch))
        {
            Interlocked.Decrement(ref _bufferedBatches);
            return newBatch;
        }

        ThrowIfTheConnectionEnded();
        return null;
    }

    /// <summary>
    /// Consume a batch of messages asynchronously.
    /// </summary>
    public async ValueTask<ReceiveResult?> ConsumeBatchAsync(CancellationToken cancellationToken = default)
    {
        var batch = ConsumeBatch();
        if (batch != null) return batch;

        try
        {
            if (await _batchChannel.Reader.WaitToReadAsync(cancellationToken))
            {
                if (_batchChannel.Reader.TryRead(out var newBatch))
                {
                    Interlocked.Decrement(ref _bufferedBatches);
                    return newBatch;
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Expected
        }
        catch (ChannelClosedException)
        {
            // Channel completed
        }

        return null;
    }

    private async Task FetcherLoopAsync()
    {
        var consecutiveEmptyFetches = 0;
        const int maxConsecutiveEmpty = 10;
        long? failingSince = null;
        var retryDelay = FirstRetryDelay;

        try
        {
            while (!_cts.Token.IsCancellationRequested)
            {
                try
                {
                    var result = await _client.Messaging.ReceiveAsync(
                        _topic, _partition, _nextFetchOffset, _maxBytesPerFetch, maxWaitMs: 5000, _cts.Token);

                    failingSince = null;
                    retryDelay = FirstRetryDelay;
                    Volatile.Write(ref _highWatermark, result.HighWatermark);

                    if (result.Messages.Count == 0)
                    {
                        _nextFetchOffset = Math.Max(_nextFetchOffset, result.NextOffset);
                        consecutiveEmptyFetches++;

                        if (_nextFetchOffset >= result.HighWatermark)
                        {
                            _endOfPartition = true;
                            SayProgress();
                        }

                        var delayMs = Math.Min(consecutiveEmptyFetches, maxConsecutiveEmpty);
                        if (delayMs > 0)
                        {
                            await Task.Delay(delayMs, _cts.Token);
                        }
                        continue;
                    }

                    consecutiveEmptyFetches = 0;
                    _endOfPartition = false;

                    // Write entire batch to channel - single channel operation per batch!
                    await _batchChannel.Writer.WriteAsync(result, _cts.Token);
                    Interlocked.Increment(ref _bufferedBatches);
                    SayProgress();

                    _nextFetchOffset = Math.Max(result.Messages[^1].Offset + 1, result.NextOffset);
                }
                catch (OperationCanceledException) when (_cts.Token.IsCancellationRequested)
                {
                    break;
                }
                catch (ChannelClosedException)
                {
                    break;
                }
                catch (Exception) when (_client.ConnectionEnded is { IsCompletedSuccessfully: true, Result: { } why })
                {
                    // The connection is gone, and with it every later fetch: the consumer's callers are told why
                    // once they have read what was fetched before.
                    _failure = why;
                    break;
                }
                catch (Exception why)
                {
                    failingSince ??= Stopwatch.GetTimestamp();
                    if (!MayPass(why) || Stopwatch.GetElapsedTime(failingSince.Value) + retryDelay > _retryFor)
                    {
                        _failure = why;
                        break;
                    }

                    try
                    {
                        await Task.Delay(retryDelay, _cts.Token);
                        retryDelay = retryDelay * 2 < LongestRetryDelay ? retryDelay * 2 : LongestRetryDelay;
                    }
                    catch (OperationCanceledException)
                    {
                        break;
                    }
                }
            }
        }
        finally
        {
            _batchChannel.Writer.TryComplete(_failure);
            _ended = true;
            SayProgress();
        }
    }

    // Whether the same fetch may succeed a moment later: a leader is being elected, or the broker is starting,
    // stopping or behind. Anything else the broker says of a fetch it says again.
    private static bool MayPass(Exception failure)
        => failure is not ProtocolException refused
            || refused.ErrorCode is SurgewaveErrorCode.NotLeader or SurgewaveErrorCode.Timeout or SurgewaveErrorCode.InternalError
                or SurgewaveErrorCode.UnknownError or SurgewaveErrorCode.CoordinatorNotAvailable or SurgewaveErrorCode.NotController;

    private void SayProgress()
        => Interlocked.Exchange(ref _progress, new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously)).TrySetResult();

    /// <summary>
    /// Waits until about <paramref name="minMessageCount"/> messages are buffered, the end of the partition is
    /// reached or the consumer is disposed.
    /// </summary>
    /// <exception cref="Exception">The consumer ended with this failure, and nothing more will be buffered.</exception>
    public async Task WaitForBufferAsync(int minMessageCount, CancellationToken cancellationToken = default)
    {
        // Estimate batches needed (assuming ~10K messages per batch with 1MB fetch)
        var minBatches = Math.Max(1, minMessageCount / 10000);
        while (true)
        {
            // Taken first, so that what happens between the check and the wait ends the wait.
            var progress = Volatile.Read(ref _progress).Task;
            if (_bufferedBatches >= minBatches || _endOfPartition)
                return;

            if (_ended)
            {
                if (_failure is { } why && _bufferedBatches <= 0)
                    ExceptionDispatchInfo.Throw(why);
                return;
            }

            await progress.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    private int _disposedOnce;

    /// <inheritdoc/>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposedOnce, 1) != 0)
            return;

        await _cts.CancelAsync();
        _batchChannel.Writer.TryComplete();
        // Said here and not only by the fetcher: a fetch under way may take its time to notice.
        _ended = true;
        SayProgress();

        try
        {
            await _fetcherTask.WaitAsync(TimeSpan.FromSeconds(5));
        }
        catch (TimeoutException)
        {
            // Force completion
        }
        catch (OperationCanceledException)
        {
            // Expected
        }
        catch (ChannelClosedException)
        {
            // Expected
        }

        _cts.Dispose();
    }
}
