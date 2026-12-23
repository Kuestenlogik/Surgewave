namespace Kuestenlogik.Surgewave.Broker.EmbeddedConnect;

/// <summary>
/// Keeps the embedded Connect worker running on the one broker of a cluster whose turn it is (#282): the leader of the
/// config topic's partition. Every broker runs this; it starts the worker when the partition's leadership comes here
/// and stops it when it goes, so a broker that fails is followed by the one the cluster elects for the partition.
/// </summary>
/// <remarks>
/// The seat is as exclusive as the leadership is. A broker that has lost it and has not heard so yet still runs its
/// worker for that moment, and its connectors with it: records can be delivered twice then, as at any restart of a
/// connector that is not exactly-once.
/// </remarks>
/// <param name="isHere">Whether it is this broker's turn now.</param>
/// <param name="changed">Completes at the next change that may alter the answer; taken before asking.</param>
/// <param name="start">Starts the worker; disposing what it returns stops it.</param>
/// <param name="retryPause">How long a start that failed is waited after before the next one.</param>
/// <param name="stopTimeout">How long a worker may take to stop before it is left to itself.</param>
/// <param name="logger">Receives what is worth logging.</param>
internal sealed partial class ConnectSeat(
    Func<bool> isHere,
    Func<Task> changed,
    Func<CancellationToken, Task<IAsyncDisposable>> start,
    TimeSpan retryPause,
    TimeSpan stopTimeout,
    ILogger logger)
{
    /// <summary>
    /// Runs until <paramref name="cancellationToken"/> is cancelled, and stops the worker before it returns. With
    /// <paramref name="failedStartEnds"/>, a start that fails is thrown rather than tried again.
    /// </summary>
    public async Task RunAsync(bool failedStartEnds, CancellationToken cancellationToken)
    {
        IAsyncDisposable? running = null;
        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                var change = changed();
                if (isHere())
                {
                    if (running is null)
                    {
                        try
                        {
                            running = await start(cancellationToken).ConfigureAwait(false);
                            // The start took its time: ask again before waiting for the next change.
                            continue;
                        }
                        catch (Exception ex) when (!failedStartEnds && !cancellationToken.IsCancellationRequested)
                        {
                            LogStartFailed(logger, ex, retryPause.TotalSeconds);
                            await Task.Delay(retryPause, cancellationToken).ConfigureAwait(false);
                            continue;
                        }
                    }
                }
                else if (running is not null)
                {
                    LogMovedAway(logger);
                    var leaving = running;
                    running = null;
                    await StopAsync(leaving).ConfigureAwait(false);
                    continue;
                }

                await change.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // The broker stops.
        }
        finally
        {
            if (running is not null)
                await StopAsync(running).ConfigureAwait(false);
        }
    }

    private async Task StopAsync(IAsyncDisposable running)
    {
        try
        {
            await running.DisposeAsync().AsTask().WaitAsync(stopTimeout).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            LogStopTimedOut(logger, stopTimeout.TotalSeconds);
        }
        catch (Exception ex)
        {
            LogStopFailed(logger, ex);
        }
    }

    [LoggerMessage(Level = LogLevel.Error, Message = "The Connect worker did not start on this broker; trying again in {Seconds} s")]
    private static partial void LogStartFailed(ILogger logger, Exception ex, double seconds);

    [LoggerMessage(Level = LogLevel.Information, Message = "Another broker leads the Connect config topic now; stopping the Connect worker here")]
    private static partial void LogMovedAway(ILogger logger);

    [LoggerMessage(Level = LogLevel.Warning, Message = "The Connect worker did not stop within {Seconds} s and is left to itself")]
    private static partial void LogStopTimedOut(ILogger logger, double seconds);

    [LoggerMessage(Level = LogLevel.Warning, Message = "The Connect worker did not stop cleanly")]
    private static partial void LogStopFailed(ILogger logger, Exception ex);
}
