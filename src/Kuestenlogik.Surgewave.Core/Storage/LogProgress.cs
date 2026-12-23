namespace Kuestenlogik.Surgewave.Core.Storage;

/// <summary>
/// How far a log is written and how far of that consumers may read, and who waits for more of either.
/// </summary>
/// <remarks>
/// A log without replicas is read up to its end. One with replicas is read up to what the in-sync replicas have as well:
/// a record past that is gone if this broker fails now, and a consumer that saw it had seen what never was.
/// </remarks>
internal sealed class LogProgress
{
    private const long NotHeld = long.MaxValue;

    private readonly Lock _gate = new();
    private readonly List<Waiter> _waiters = [];
    private long _written;
    private long _replicated = NotHeld;

    /// <summary>The offset behind the last record that is written.</summary>
    public long Written => Volatile.Read(ref _written);

    /// <summary>The offset behind the last record a consumer may read.</summary>
    public long HighWatermark => Math.Min(Volatile.Read(ref _written), Volatile.Read(ref _replicated));

    /// <summary>Whether consumers wait for the replicas.</summary>
    public bool IsHeld => Volatile.Read(ref _replicated) != NotHeld;

    /// <summary>The records up to <paramref name="end"/> are written.</summary>
    public void Wrote(long end)
    {
        if (Raise(ref _written, end))
            Notify();
    }

    /// <summary>
    /// What is written from now on waits for the replicas. <paramref name="known"/> is how far they were when the log was
    /// last held, for one that was opened since.
    /// </summary>
    public void Hold(long? known)
    {
        if (Interlocked.CompareExchange(ref _replicated, known ?? Written, NotHeld) == NotHeld && known is null)
        {
            // A write that ended in between was readable already, and what was is not taken back.
            Raise(ref _replicated, Written);
        }
    }

    /// <summary>The replicas have the records up to <paramref name="end"/>.</summary>
    public void Replicated(long end)
    {
        if (IsHeld && Raise(ref _replicated, Math.Min(end, Written)))
            Notify();
    }

    /// <summary>There is no replica to wait for.</summary>
    public void Release()
    {
        if (Interlocked.Exchange(ref _replicated, NotHeld) != NotHeld)
            Notify();
    }

    /// <summary>The log ends at <paramref name="end"/> now, which may be before where it did.</summary>
    public void EndsAt(long end)
    {
        Volatile.Write(ref _written, end);
        if (IsHeld)
            Volatile.Write(ref _replicated, Math.Min(Volatile.Read(ref _replicated), end));
    }

    /// <summary>Waits until a consumer may read the record at <paramref name="offset"/>.</summary>
    public Task<bool> WaitToReadAsync(long offset, TimeSpan timeout, CancellationToken cancellationToken)
        => WaitAsync(new Waiter(offset, forWritten: false), timeout, cancellationToken);

    /// <summary>Waits until the record at <paramref name="offset"/> is written.</summary>
    public Task<bool> WaitForWrittenAsync(long offset, TimeSpan timeout, CancellationToken cancellationToken)
        => WaitAsync(new Waiter(offset, forWritten: true), timeout, cancellationToken);

    /// <summary>The log is closed: who waits still is not answered any more.</summary>
    public void Cancel()
    {
        lock (_gate)
        {
            foreach (var waiter in _waiters)
                waiter.Done.TrySetCanceled();
            _waiters.Clear();
        }
    }

    private static bool Raise(ref long value, long to)
    {
        long current;
        do
        {
            current = Volatile.Read(ref value);
            if (to <= current)
                return false;
        }
        while (Interlocked.CompareExchange(ref value, to, current) != current);

        return true;
    }

    private bool IsReached(Waiter waiter) => waiter.Offset < (waiter.ForWritten ? Written : HighWatermark);

    private void Notify()
    {
        lock (_gate)
        {
            for (var i = _waiters.Count - 1; i >= 0; i--)
            {
                if (IsReached(_waiters[i]))
                {
                    _waiters[i].Done.TrySetResult();
                    _waiters.RemoveAt(i);
                }
            }
        }
    }

    private async Task<bool> WaitAsync(Waiter waiter, TimeSpan timeout, CancellationToken cancellationToken)
    {
        lock (_gate)
        {
            if (IsReached(waiter))
                return true;
            _waiters.Add(waiter);
        }

        try
        {
            using var cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            cts.CancelAfter(timeout);

            // Not by an exception: a fetch of many partitions waits on all of them and gives up on all but one.
            await waiter.Done.Task.WaitAsync(cts.Token).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            return waiter.Done.Task.IsCompletedSuccessfully;
        }
        finally
        {
            lock (_gate)
                _waiters.Remove(waiter);
        }
    }

    private sealed class Waiter(long offset, bool forWritten)
    {
        public long Offset { get; } = offset;
        public bool ForWritten { get; } = forWritten;
        public TaskCompletionSource Done { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }
}
