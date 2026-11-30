using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Clustering.Tests;

/// <summary>
/// What a component starts beside what it is doing has ended when its stop returns (#266).
/// </summary>
/// <remarks>
/// The controller started taking office, the internal topics and a rebalance with <c>_ = Task.Run(...)</c>: its
/// stop waited for none of them, so they still ran when it had returned.
/// </remarks>
[Trait("Category", TestCategories.Unit)]
public sealed class BackgroundWorkTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(30);

    [Fact]
    public async Task TheStopReturnsWhenTheWorkThatWasStartedHasEnded()
    {
        var ct = TestContext.Current.CancellationToken;
        var work = new BackgroundWork();
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var ended = false;
        work.Start(async () =>
        {
            started.TrySetResult();
            await release.Task;
            ended = true;
        });
        await started.Task.WaitAsync(Bound, ct);

        var stop = work.StopAsync();
        Assert.False(stop.IsCompleted);

        release.TrySetResult();
        await stop.WaitAsync(Bound, ct);
        Assert.True(ended);
    }

    [Fact]
    public async Task NothingIsStartedAfterTheStop()
    {
        var ct = TestContext.Current.CancellationToken;
        var work = new BackgroundWork();
        await work.StopAsync().WaitAsync(Bound, ct);

        var ran = false;
        work.Start(() =>
        {
            ran = true;
            return Task.CompletedTask;
        });

        // A second stop waits for whatever a start after the first one had begun: nothing.
        await work.StopAsync().WaitAsync(Bound, ct);
        Assert.False(ran);
    }

    [Fact]
    public async Task WorkThatFailsOrIsCancelledHasEndedToo()
    {
        var ct = TestContext.Current.CancellationToken;
        var work = new BackgroundWork();
        using var cancelled = new CancellationTokenSource();
        work.Start(() => throw new InvalidOperationException("the work's own to log"));
        work.Start(() => Task.Delay(Timeout.Infinite, cancelled.Token));

        await cancelled.CancelAsync();
        await work.StopAsync().WaitAsync(Bound, ct);
    }
}
