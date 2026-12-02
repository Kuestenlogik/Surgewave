using System.Diagnostics;

namespace Kuestenlogik.Surgewave.Testing;

/// <summary>
/// Drives a client until it has reached a state (#259).
/// </summary>
/// <remarks>
/// A Kafka client tells nobody that its group has rebalanced: it joins, gives partitions up and takes them from
/// inside its own <c>Consume</c>, which is also the call that waits for the broker. So a test that waits for a
/// client's state calls it again and again, and each call is the wait — there is no pause between two of them, where
/// there used to be one. For a state of a broker, <see cref="TestSignals"/> waits on the broker's own word.
/// </remarks>
public static class ClientDrive
{
    /// <summary>
    /// Calls <paramref name="step"/>, which drives the client once and says whether the state is reached, until it
    /// is; false where it is not by <paramref name="timeout"/>.
    /// </summary>
    public static bool Until(Func<bool> step, TimeSpan timeout, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(step);

        var started = Stopwatch.GetTimestamp();
        while (true)
        {
            ct.ThrowIfCancellationRequested();
            if (step())
                return true;
            if (Stopwatch.GetElapsedTime(started) >= timeout)
                return false;
        }
    }

    /// <summary>
    /// As <see cref="Until"/>, for a step that is a request of its own — a tool run against the cluster, an admin
    /// call — and is asked again when its answer is not the one waited for.
    /// </summary>
    public static async Task<bool> UntilAsync(Func<Task<bool>> step, TimeSpan timeout, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(step);

        var started = Stopwatch.GetTimestamp();
        while (true)
        {
            ct.ThrowIfCancellationRequested();
            if (await step().ConfigureAwait(false))
                return true;
            if (Stopwatch.GetElapsedTime(started) >= timeout)
                return false;
        }
    }
}
