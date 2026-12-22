using Kuestenlogik.Surgewave.Broker.Startup;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests;

/// <summary>
/// How long a starting broker waits for the metadata log and its registration (#263): for as long as it takes, or for
/// what InitialBrokerRegistrationTimeoutMs gives it. That it exits with code 1 is the boot tests' to show.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class CatchUpDeadlineTests : IDisposable
{
    private readonly FakeTimeProvider _time = new();
    private readonly Lifetime _lifetime = new();
    private readonly TaskCompletionSource _caughtUp = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public void Dispose() => _lifetime.Dispose();

    [Fact]
    public async Task WithoutADeadlineTheBrokerWaitsForAsLongAsItTakes()
    {
        var watch = Watch(TimeSpan.Zero);

        for (var i = 0; i < 100; i++)
            _time.Advance(CatchUpDeadline.ReminderInterval);
        Assert.False(_lifetime.Stopped);

        _caughtUp.SetResult();
        await watch.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);
        Assert.False(_lifetime.Stopped);
    }

    [Fact]
    public async Task ABrokerThatCaughtUpInTimeRunsOn()
    {
        var watch = Watch(TimeSpan.FromSeconds(10));

        _time.Advance(TimeSpan.FromSeconds(9));
        _caughtUp.SetResult();
        await watch.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);
        _time.Advance(TimeSpan.FromSeconds(9));

        Assert.False(_lifetime.Stopped);
    }

    [Fact]
    public async Task ABrokerThatStopsWhileItWaitsIsNoLongerWatched()
    {
        var watch = Watch(TimeSpan.FromSeconds(10));

        _lifetime.StopApplication();

        await watch.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);
    }

    private Task Watch(TimeSpan timeout) =>
        new CatchUpDeadline(timeout, _lifetime, NullLogger.Instance, _time).WatchAsync(_caughtUp.Task);

    private sealed class Lifetime : IHostApplicationLifetime, IDisposable
    {
        private readonly CancellationTokenSource _stopping = new();

        public bool Stopped => _stopping.IsCancellationRequested;
        public CancellationToken ApplicationStarted => CancellationToken.None;
        public CancellationToken ApplicationStopping => _stopping.Token;
        public CancellationToken ApplicationStopped => CancellationToken.None;

        public void StopApplication() => _stopping.Cancel();

        public void Dispose() => _stopping.Dispose();
    }
}
