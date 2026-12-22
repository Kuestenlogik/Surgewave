using Kuestenlogik.Surgewave.Broker.EmbeddedConnect;
using Kuestenlogik.Surgewave.Core.Util;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests.EmbeddedConnect;

/// <summary>
/// The embedded Connect worker runs while it is this broker's turn and at no other time (#282).
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class ConnectSeatTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(30);

    private readonly ChangeSignal _changed = new();
    private readonly SemaphoreSlim _started = new(0);
    private readonly SemaphoreSlim _stopped = new(0);
    private volatile bool _here;
    private int _running;
    private int _failures;

    [Fact]
    public async Task TheWorkerFollowsTheSeat()
    {
        var ct = TestContext.Current.CancellationToken;
        using var broker = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var running = Seat().RunAsync(failedStartEnds: false, broker.Token);
        Assert.Equal(0, _running);

        for (var turn = 0; turn < 2; turn++)
        {
            Move(here: true);
            Assert.True(await _started.WaitAsync(Bound, ct));
            Move(here: false);
            Assert.True(await _stopped.WaitAsync(Bound, ct));
        }

        // A change that is not about the seat starts no second worker, and the broker's stop stops the one there is.
        Move(here: true);
        Assert.True(await _started.WaitAsync(Bound, ct));
        _changed.Notify();
        await broker.CancelAsync();
        await running.WaitAsync(Bound, ct);
        Assert.Equal(0, _running);
        Assert.Equal(0, _started.CurrentCount);
    }

    [Fact]
    public async Task AStartThatFailsIsTriedAgain()
    {
        var ct = TestContext.Current.CancellationToken;
        _failures = 2;
        _here = true;
        using var broker = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var running = Seat().RunAsync(failedStartEnds: false, broker.Token);

        Assert.True(await _started.WaitAsync(Bound, ct));
        await broker.CancelAsync();
        await running.WaitAsync(Bound, ct);
        Assert.Equal(0, _failures);
    }

    [Fact]
    public async Task OnASingleBrokerAStartThatFailsIsTheEnd()
    {
        _failures = 1;
        _here = true;

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            Seat().RunAsync(failedStartEnds: true, TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task AWorkerThatDoesNotStopIsNotWaitedForForever()
    {
        var ct = TestContext.Current.CancellationToken;
        _here = true;
        using var broker = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var never = new TaskCompletionSource();
        var seat = new ConnectSeat(() => _here, () => _changed.Next, _ =>
        {
            _started.Release();
            return Task.FromResult<IAsyncDisposable>(new Worker(() => never.Task));
        }, TimeSpan.FromMilliseconds(10), TimeSpan.FromMilliseconds(50), NullLogger.Instance);

        var running = seat.RunAsync(failedStartEnds: false, broker.Token);
        Assert.True(await _started.WaitAsync(Bound, ct));
        await broker.CancelAsync();
        await running.WaitAsync(Bound, ct);
        never.SetResult();
    }

    private ConnectSeat Seat() => new(() => _here, () => _changed.Next, _ =>
    {
        if (_failures > 0)
        {
            _failures--;
            throw new InvalidOperationException("no leader for the store");
        }
        Assert.Equal(1, Interlocked.Increment(ref _running));
        _started.Release();
        return Task.FromResult<IAsyncDisposable>(new Worker(() =>
        {
            Interlocked.Decrement(ref _running);
            _stopped.Release();
            return Task.CompletedTask;
        }));
    }, TimeSpan.FromMilliseconds(10), Bound, NullLogger.Instance);

    private void Move(bool here)
    {
        _here = here;
        _changed.Notify();
    }

    private sealed class Worker(Func<Task> stop) : IAsyncDisposable
    {
        public ValueTask DisposeAsync() => new(stop());
    }
}
