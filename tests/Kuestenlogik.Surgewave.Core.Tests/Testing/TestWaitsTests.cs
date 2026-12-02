using System.Net;
using System.Net.Sockets;
using Kuestenlogik.Surgewave.Core.Util;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Core.Tests.Testing;

/// <summary>
/// What the tests wait with and take their ports from (#243, #259, #277): a wait ends on the signal and not on a
/// look some time later, and a port is handed out once.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class TestWaitsTests
{
    [Fact]
    public async Task AWaitEndsWhenTheChangeIsSignalled()
    {
        var changed = new ChangeSignal();
        var reached = false;

        var wait = TestSignals.WaitForAsync(
            () => reached, () => [changed.Next], TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);
        Assert.False(wait.IsCompleted);

        reached = true;
        changed.Notify();

        Assert.True(await wait);
    }

    [Fact]
    public async Task AWaitDoesNotEndOnAChangeThatIsNotTheOneWaitedFor()
    {
        var changed = new ChangeSignal();
        var looks = 0;
        var value = 0;

        var wait = TestSignals.WaitForAsync(
            () =>
            {
                Interlocked.Increment(ref looks);
                return Volatile.Read(ref value) == 2;
            },
            () => [changed.Next], TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);

        Volatile.Write(ref value, 1);
        changed.Notify();
        Volatile.Write(ref value, 2);
        changed.Notify();

        Assert.True(await wait);
        // Looked at when it began and after each change, and at no other time.
        Assert.InRange(Volatile.Read(ref looks), 2, 3);
    }

    [Fact]
    public async Task AWaitThatIsNotAnsweredEndsFalseAtItsBound()
    {
        var changed = new ChangeSignal();

        Assert.False(await TestSignals.WaitForAsync(
            () => false, () => [changed.Next], TimeSpan.FromMilliseconds(50), TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task AWaitForWhatAlreadyHoldsEndsAtOnce()
    {
        Assert.True(await TestSignals.WaitForAsync(
            () => true, () => [], TimeSpan.Zero, TestContext.Current.CancellationToken));
    }

    [Fact]
    public void APortIsHandedOutOnceAndCanBeBound()
    {
        var ports = Enumerable.Range(0, 8).AsParallel().SelectMany(_ => TestPorts.Reserve(25)).ToList();

        Assert.Equal(ports.Count, ports.Distinct().Count());
        Assert.All(ports, port => Assert.InRange(port, 20_000, 29_999));

        using var listener = new TcpListener(IPAddress.Loopback, ports[0]);
        listener.Start();
    }
}
