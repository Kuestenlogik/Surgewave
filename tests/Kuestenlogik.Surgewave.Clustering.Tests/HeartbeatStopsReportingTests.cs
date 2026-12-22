using Kuestenlogik.Surgewave.Clustering.Cluster;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Clustering.Tests;

/// <summary>
/// A health check does not wait for the handling of the failures it finds, and a heartbeat manager that has been
/// stopped reports no further peer failed.
///
/// <para>One health check goes through every watched peer. It used to await the failure handler of each it found
/// failed before it looked at the next: a second broker that failed while the controller dealt with the first — one
/// commit per partition — was found only afterwards (#257), and a check held up in a handler went on to the next peer
/// however long ago the manager had been stopped, on a controller that had stopped already, see
/// <see cref="StoppedControllerDecidesNothingTests"/>.</para>
/// </summary>
public sealed class HeartbeatStopsReportingTests
{
    private const int LocalBroker = 1;

    private readonly ClusteringConfig _config = new() { BrokerId = LocalBroker, Host = "127.0.0.1", Port = 9092 };
    private readonly List<int> _reported = [];
    private readonly TaskCompletionSource _handled = new(TaskCreationOptions.RunContinuationsAsynchronously);

    [Fact(Timeout = 60_000)]
    public async Task AFailureHandlerThatDoesNotReturn_DoesNotHoldUpTheNextFailure()
    {
        await using var heartbeats = Watching(2, 3, 4);
        var bothReported = Reports(heartbeats, count: 2);
        var thirdReported = Reports(heartbeats, count: 3);

        // Both failed peers are found by one check, though neither handler returns.
        Fail(heartbeats, 2);
        Fail(heartbeats, 3);
        var handling = heartbeats.CheckBrokerHealthAsync(TestContext.Current.CancellationToken);
        await bothReported.WaitAsync(TestContext.Current.CancellationToken);
        Assert.False(handling.IsCompleted);

        // And one that fails later by the next check, with the first two still being handled.
        Fail(heartbeats, 4);
        _ = heartbeats.CheckBrokerHealthAsync(TestContext.Current.CancellationToken);
        await thirdReported.WaitAsync(TestContext.Current.CancellationToken);

        lock (_reported) Assert.Equal([2, 3, 4], _reported.Order());
        _handled.SetResult();
        await handling;
    }

    [Fact(Timeout = 60_000)]
    public async Task AStopDuringTheHandlingOfOneFailure_ReportsNoFurtherPeerFailed()
    {
        await using var heartbeats = Watching(2, 3);
        var reported = Reports(heartbeats, count: 1);

        Fail(heartbeats, 2);
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        var handling = heartbeats.CheckBrokerHealthAsync(stop.Token);
        await reported.WaitAsync(TestContext.Current.CancellationToken);

        // Stopped while the first failure is being handled, as a broker is whose shutdown ends that handling.
        await stop.CancelAsync();
        Fail(heartbeats, 3);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => heartbeats.CheckBrokerHealthAsync(stop.Token));

        _handled.SetResult();
        await handling;
        lock (_reported) Assert.Equal([2], _reported);
        Assert.True(heartbeats.AllBrokerHealth[3].IsAlive,
            "broker 3 was marked failed by a heartbeat manager that had been stopped");
    }

    private HeartbeatManager Watching(params int[] peers)
    {
        var heartbeats = new HeartbeatManager(NullLogger<HeartbeatManager>.Instance, new ClusterState(), _config);
        foreach (var peer in peers)
            _ = heartbeats.ProcessHeartbeat(new HeartbeatRequest(peer, 0, 0, LocalBroker, 0));

        heartbeats.OnBrokerFailed += async (_, e) =>
        {
            lock (_reported) _reported.Add(e.BrokerId);
            await _handled.Task;
        };
        return heartbeats;
    }

    /// <summary>Past the failure count: the next health check finds the peer failed.</summary>
    private void Fail(HeartbeatManager heartbeats, int peer)
    {
        for (var i = 0; i < _config.MaxHeartbeatFailures; i++)
            heartbeats.AllBrokerHealth[peer].RecordFailure();
    }

    private Task Reports(HeartbeatManager heartbeats, int count)
    {
        var reached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var seen = 0;
        heartbeats.OnBrokerFailed += (_, _) =>
        {
            if (Interlocked.Increment(ref seen) == count) reached.TrySetResult();
            return Task.CompletedTask;
        };
        return reached.Task;
    }
}
