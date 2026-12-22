namespace Kuestenlogik.Surgewave.Clustering.Replication;

/// <summary>
/// Work that brings about a state and is asked for whenever that state may have changed: one run at a time, and asked
/// for while it runs, it is run once more when it ends. However often it was asked for in between, that one run sees
/// everything the askers saw.
/// </summary>
/// <remarks>
/// The call that arrived during a run used to be dropped. The run had looked at the cluster before the change the call
/// was about, so nobody acted on it (#184).
/// </remarks>
internal sealed class CoalescedWork
{
    // How often the work was asked for since the run under way began, that run included; 0 while none is.
    private int _asked;

    /// <summary>Runs <paramref name="work"/>, or leaves it to the run under way, which then goes round again.</summary>
    public async Task RunAsync(Func<Task> work)
    {
        if (Interlocked.Increment(ref _asked) > 1)
            return;

        int answered;
        do
        {
            answered = Volatile.Read(ref _asked);
            try
            {
                await work().ConfigureAwait(false);
            }
            catch
            {
                Interlocked.Exchange(ref _asked, 0);
                throw;
            }
        }
        while (Interlocked.CompareExchange(ref _asked, 0, answered) != answered);
    }
}
