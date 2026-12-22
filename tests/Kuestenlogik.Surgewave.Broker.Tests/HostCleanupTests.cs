using Kuestenlogik.Surgewave.Broker.Lifecycle;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests;

/// <summary>The shipped broker stops its services in one place and in one order (#311).</summary>
[Trait("Category", TestCategories.Unit)]
public sealed class HostCleanupTests
{
    [Fact]
    public async Task ServicesTheContainerCreatedAreStoppedOnceAndInTheOrderGiven()
    {
        var stopped = new List<string>();
        await using (var container = new ServiceCollection()
            .AddSingleton(_ => new First(stopped))
            .AddSingleton(_ => new Second(stopped))
            .BuildServiceProvider())
        {
            // Created in this order: the container alone would stop the second one first.
            var first = container.GetRequiredService<First>();
            var second = container.GetRequiredService<Second>();

            Assert.True(await new HostCleanup(NullLogger.Instance).Then(first).Then(null).Then(second).RunAsync());
            Assert.Equal(["First", "Second"], stopped);
        }

        // The container disposed both once more, and nothing was stopped again.
        Assert.Equal(["First", "Second"], stopped);
    }

    [Fact]
    public async Task AServiceThatFailsToStopDoesNotKeepTheOthersRunning()
    {
        var stopped = new List<string>();

        var clean = await new HostCleanup(NullLogger.Instance)
            .Then(new Failing())
            .Then(new Second(stopped))
            .RunAsync();

        Assert.False(clean);
        Assert.Equal(["Second"], stopped);
    }

    private abstract class Service(List<string> stopped) : IAsyncDisposable
    {
        private int _disposedOnce;

        public ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposedOnce, 1) == 0)
                stopped.Add(GetType().Name);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class First(List<string> stopped) : Service(stopped);

    private sealed class Second(List<string> stopped) : Service(stopped);

    private sealed class Failing : IAsyncDisposable
    {
        public ValueTask DisposeAsync() => throw new InvalidOperationException("the disk is gone");
    }
}
