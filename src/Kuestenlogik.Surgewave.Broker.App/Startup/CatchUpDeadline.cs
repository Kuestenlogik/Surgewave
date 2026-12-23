namespace Kuestenlogik.Surgewave.Broker.Startup;

/// <summary>
/// Follows a starting broker while it catches up with the metadata log: says every now and then that it still waits,
/// and stops it when it has waited for as long as it may (#263).
/// </summary>
/// <remarks>
/// A broker of a cluster without a quorum said once that it catches up, and nothing after that. Without a deadline it
/// waits on: it may be one of the voters the quorum is short of.
/// </remarks>
/// <param name="timeout">How long the broker may wait; zero for as long as it takes.</param>
/// <param name="lifetime">Stops the application when the deadline has passed.</param>
/// <param name="logger">Receives what is worth logging.</param>
/// <param name="time">The clock, the one of the system by default.</param>
internal sealed class CatchUpDeadline(TimeSpan timeout, IHostApplicationLifetime lifetime, ILogger logger, TimeProvider? time = null)
{
    internal static readonly TimeSpan ReminderInterval = TimeSpan.FromSeconds(30);

    private readonly TimeProvider _time = time ?? TimeProvider.System;

    /// <summary>Completes once <paramref name="caughtUp"/> has, the broker stops, or the deadline has passed.</summary>
    public async Task WatchAsync(Task caughtUp)
    {
        var started = _time.GetTimestamp();
        while (true)
        {
            var waited = _time.GetElapsedTime(started);
            if (timeout > TimeSpan.Zero && waited >= timeout)
            {
                logger.LogCritical(
                    "The broker has not caught up with the metadata log and been registered within {Timeout}; stopping it (InitialBrokerRegistrationTimeoutMs)",
                    timeout);
                Environment.ExitCode = 1;
                lifetime.StopApplication();
                return;
            }

            var next = timeout > TimeSpan.Zero && timeout - waited < ReminderInterval ? timeout - waited : ReminderInterval;
            try
            {
                await caughtUp.WaitAsync(next, _time, lifetime.ApplicationStopping).ConfigureAwait(false);
                return;
            }
            catch (TimeoutException)
            {
                logger.LogWarning(
                    "Still waiting for a quorum of the controller voters and the registration with the controller, for {Waited:F0} s now; clients are not answered until then",
                    _time.GetElapsedTime(started).TotalSeconds);
            }
            catch (OperationCanceledException)
            {
                // The broker stops.
                return;
            }
        }
    }
}
