using Kuestenlogik.Surgewave.Core.Models;

namespace Kuestenlogik.Surgewave.Core.Storage;

/// <summary>The next committed records of one partition.</summary>
public readonly record struct TopicRecords(int Partition, IReadOnlyList<Message> Records);

/// <summary>
/// Follows a topic for a client that knows no partitions: AMQP and WebSocket (#335). It hands out the committed
/// records of every partition the broker holds of it, in order within a partition, and waits for the next on what the
/// log tells rather than by looking again.
/// </summary>
/// <remarks>
/// The topic need not exist yet, and may get more partitions: a partition that comes later is read from its start.
/// Not for concurrent use.
/// </remarks>
public sealed class TopicReader
{
    private readonly LogManager _logManager;
    private readonly string _topic;
    private readonly ITransactionOutcomes? _outcomes;
    private readonly SortedDictionary<int, Position> _positions = [];
    private int _last = -1;

    /// <summary>Creates a reader of <paramref name="topic"/>.</summary>
    /// <param name="logManager">The logs of this broker.</param>
    /// <param name="topic">The topic to follow.</param>
    /// <param name="startAt">
    /// The offset to start a partition at that is there now; absent, its start. An offset before the start of the log
    /// is the start.
    /// </param>
    /// <param name="outcomes">How transactions ended; absent on a broker without any.</param>
    public TopicReader(
        LogManager logManager, string topic, Func<IPartitionLog, long>? startAt = null, ITransactionOutcomes? outcomes = null)
    {
        ArgumentNullException.ThrowIfNull(logManager);
        ArgumentException.ThrowIfNullOrEmpty(topic);
        _logManager = logManager;
        _topic = topic;
        _outcomes = outcomes;
        foreach (var log in PartitionsOf(logManager, topic))
            _positions[log.TopicPartition.Partition] = new Position(log, startAt?.Invoke(log) ?? 0);
    }

    /// <summary>The logs this broker holds of a topic's partitions.</summary>
    public static IEnumerable<IPartitionLog> PartitionsOf(LogManager logManager, string topic)
    {
        ArgumentNullException.ThrowIfNull(logManager);
        // A log can be there before the topic's metadata is.
        var count = Math.Max(1, logManager.KnownTopic(topic)?.PartitionCount ?? 0);
        for (var partition = 0; partition < count; partition++)
        {
            if (logManager.GetLog(new TopicPartition { Topic = topic, Partition = partition }) is { } log)
                yield return log;
        }
    }

    /// <summary>
    /// The next records of one partition, the partitions taking turns; waits until there are some.
    /// </summary>
    /// <exception cref="ObjectDisposedException">The broker's logs are closed.</exception>
    public async Task<TopicRecords> ReadAsync(int maxBytes = 64 * 1024, CancellationToken cancellationToken = default)
    {
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            // Taken before looking, so what changes meanwhile is not missed.
            var topicsChanged = _logManager.TopicsChanged;
            _logManager.ThrowIfDisposed();
            var ended = _outcomes?.Ended;
            FollowPartitions();

            var awaitsOutcome = false;
            foreach (var position in _positions.Values.Where(p => p.Partition > _last).Concat(_positions.Values.Where(p => p.Partition <= _last)).ToList())
            {
                // Read on past what holds no record for a client: markers and aborted transactions.
                CommittedRead read;
                do
                {
                    position.SeenHighWatermark = position.Log.HighWatermark;
                    read = await LogRecords.ReadCommittedAsync(position.Log, position.Next, maxBytes, _outcomes, cancellationToken).ConfigureAwait(false);
                    var advanced = read.NextOffset > position.Next;
                    position.Next = read.NextOffset;
                    if (read.Records.Count > 0)
                    {
                        _last = position.Partition;
                        return new TopicRecords(position.Partition, read.Records);
                    }

                    if (!advanced)
                        break;
                }
                while (true);
                awaitsOutcome |= read.AwaitsOutcome;
            }

            using var waiting = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            var signals = new List<Task> { topicsChanged };
            if (awaitsOutcome && ended is not null)
                signals.Add(ended);
            // Past the high watermark seen, not only the position: records of an open transaction are there already.
            signals.AddRange(_positions.Values.Select(p => (Task)p.Log.WaitForDataAsync(
                Math.Max(p.Next, p.SeenHighWatermark), Timeout.InfiniteTimeSpan, waiting.Token)));
            // A reader of no partition yet has only the signals, which a cancellation does not complete.
            await Task.WhenAny(signals).WaitAsync(cancellationToken).ConfigureAwait(false);
            await waiting.CancelAsync().ConfigureAwait(false);
        }
    }

    // A partition that is new, or whose topic was deleted and created again, starts at its beginning.
    private void FollowPartitions()
    {
        var logs = PartitionsOf(_logManager, _topic).ToList();
        foreach (var gone in _positions.Keys.Except(logs.Select(l => l.TopicPartition.Partition)).ToList())
            _positions.Remove(gone);
        foreach (var log in logs)
        {
            if (!_positions.TryGetValue(log.TopicPartition.Partition, out var position) || !ReferenceEquals(position.Log, log))
                _positions[log.TopicPartition.Partition] = new Position(log, 0);
        }
    }

    private sealed class Position(IPartitionLog log, long next)
    {
        public IPartitionLog Log { get; } = log;
        public int Partition { get; } = log.TopicPartition.Partition;
        public long Next { get; set; } = next;
        public long SeenHighWatermark { get; set; }
    }
}
