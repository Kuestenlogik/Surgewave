namespace Kuestenlogik.Surgewave.Clustering.Replication;

/// <summary>
/// The work a component starts beside what it is doing, and waits for when it stops (#266).
/// </summary>
/// <remarks>
/// Started with <c>_ = Task.Run(...)</c>, such work had no owner: nothing waited for it, so it still ran when its
/// component's stop had returned, and what it threw was never looked at. Here it is started through
/// <see cref="Start"/>, and <see cref="StopAsync"/> starts no more of it and returns when what was started has
/// ended. The work is told to end by its own cancellation token, which the component cancels before it stops.
/// </remarks>
internal sealed class BackgroundWork
{
    private readonly Lock _lock = new();
    private readonly HashSet<Task> _running = [];
    private bool _stopped;

    /// <summary>
    /// Starts <paramref name="work"/> off the caller's thread, unless the component has stopped. What it throws
    /// is the work's own to log: it is observed here and goes nowhere.
    /// </summary>
    public void Start(Func<Task> work)
    {
        lock (_lock)
        {
            if (_stopped)
                return;

            var task = Task.Run(work);
            _running.Add(task);
            _ = task.ContinueWith(
                ended =>
                {
                    _ = ended.Exception;
                    lock (_lock)
                        _running.Remove(ended);
                },
                CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
        }
    }

    /// <summary>
    /// Starts no further work and completes when the work that was started has ended. The same on every call.
    /// </summary>
    public async Task StopAsync()
    {
        Task[] running;
        lock (_lock)
        {
            _stopped = true;
            running = [.. _running];
        }

        try
        {
            await Task.WhenAll(running).ConfigureAwait(false);
        }
        catch (Exception)
        {
            // Cancelled with its component, or failed: either way it has ended, which is what is waited for.
        }
    }
}
