using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Runtime.Versioning;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Testing.Network;
using Kuestenlogik.Surgewave.Transport.Tests.Fakes;
using Xunit;

namespace Kuestenlogik.Surgewave.Transport.Tests;

/// <summary>
/// A broker that is there and does not answer ends the connection, and one that only takes its time does not (#301).
/// Over TCP and QUIC, pipelined and with one request at a time.
/// </summary>
[SupportedOSPlatform("windows")]
[SupportedOSPlatform("linux")]
[SupportedOSPlatform("macos")]
public sealed class ResponseTimeoutTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(30);

    // Short enough to wait out several times, long enough for a busy machine to answer a ping in the half of it.
    private static readonly TimeSpan Silence = TimeSpan.FromSeconds(1);

    public static TheoryData<SurgewaveTransportType, bool> EveryTransportAndMode => new()
    {
        { SurgewaveTransportType.Tcp, true },
        { SurgewaveTransportType.Tcp, false },
        { SurgewaveTransportType.Quic, true },
        { SurgewaveTransportType.Quic, false },
    };

    public static TheoryData<SurgewaveTransportType> EveryTransport => [SurgewaveTransportType.Tcp, SurgewaveTransportType.Quic];

    [Theory]
    [MemberData(nameof(EveryTransportAndMode))]
    public async Task ABrokerThatAnswersNothingLosesTheConnection(SurgewaveTransportType type, bool pipelining)
    {
        ConnectionLossTests.SkipWithout(type);
        var ct = TestContext.Current.CancellationToken;
        await using var server = await DroppingNativeServer.StartAsync(type, ct);
        var asked = new ConcurrentQueue<SurgewaveOpCode>();
        server.OnRequest = request => { asked.Enqueue(request.OpCode); return Task.CompletedTask; };
        await using var transport = await ConnectionLossTests.ConnectAsync(type, server.Port, pipelining, Silence);

        var started = Stopwatch.GetTimestamp();
        var request = transport.SendRequestAsync(SurgewaveOpCode.ProduceBatch, new byte[64], compress: false, ct).AsTask();

        var failure = await Assert.ThrowsAnyAsync<IOException>(() => request.WaitAsync(Bound, ct));
        Assert.True(Stopwatch.GetElapsedTime(started) >= Silence * 0.9, "given up before the time was over");
        Assert.Contains("did not answer", failure.Message, StringComparison.Ordinal);
        Assert.Contains($"127.0.0.1:{server.Port}", failure.Message, StringComparison.Ordinal);
        Assert.Equal([SurgewaveOpCode.ProduceBatch, SurgewaveOpCode.Ping], asked);

        Assert.False(transport.IsConnected);
        Assert.Contains("did not answer", (await transport.ConnectionEnded.WaitAsync(Bound, ct)).Message, StringComparison.Ordinal);
        await Assert.ThrowsAnyAsync<IOException>(
            () => transport.SendRequestAsync(SurgewaveOpCode.Fetch, new byte[8], compress: false, ct).AsTask().WaitAsync(Bound, ct));
    }

    /// <summary>A fetch waits for records and a join for its group: the broker answers the ping, and goes on waiting.</summary>
    [Theory]
    [MemberData(nameof(EveryTransportAndMode))]
    public async Task AWaitLongerThanTheTimeoutIsWaitedOutWhereTheBrokerAnswersPings(SurgewaveTransportType type, bool pipelining)
    {
        ConnectionLossTests.SkipWithout(type);
        var ct = TestContext.Current.CancellationToken;
        await using var server = await DroppingNativeServer.StartAsync(type, ct);
        uint waiting = 0;
        var pings = 0;
        server.OnRequest = async request =>
        {
            if (request.OpCode == SurgewaveOpCode.JoinGroup)
            {
                waiting = request.RequestId;
                return;
            }

            // The third ping's answer comes behind the one that was waited for: the next request passes it over.
            if (request.OpCode == SurgewaveOpCode.Ping && ++pings == 3)
                await server.WriteAsync(waiting, SurgewaveOpCode.JoinGroup, [1, 2, 3]);

            await server.WriteAsync(request.RequestId, request.OpCode, [42]);
        };
        await using var transport = await ConnectionLossTests.ConnectAsync(type, server.Port, pipelining, Silence);

        var join = await transport.SendRequestAsync(SurgewaveOpCode.JoinGroup, new byte[64], compress: false, ct).AsTask().WaitAsync(Bound, ct);
        Assert.Equal([1, 2, 3], join.Payload.ToArray());

        var next = await transport.SendRequestAsync(SurgewaveOpCode.Fetch, new byte[8], compress: false, ct).AsTask().WaitAsync(Bound, ct);
        Assert.Equal([42], next.Payload.ToArray());
        Assert.True(transport.IsConnected);
    }

    /// <summary>What arrives of an answer counts, not only a whole one.</summary>
    [Theory]
    [MemberData(nameof(EveryTransportAndMode))]
    public async Task AnAnswerThatArrivesSlowlyIsNotGivenUp(SurgewaveTransportType type, bool pipelining)
    {
        ConnectionLossTests.SkipWithout(type);
        var ct = TestContext.Current.CancellationToken;
        await using var server = await DroppingNativeServer.StartAsync(type, ct);
        server.OnRequest = request => server.WriteAsync(request.RequestId, request.OpCode, new byte[20], betweenBytes: Silence / 12);
        await using var transport = await ConnectionLossTests.ConnectAsync(type, server.Port, pipelining, Silence);

        var answer = await transport.SendRequestAsync(SurgewaveOpCode.Fetch, new byte[8], compress: false, ct).AsTask().WaitAsync(Bound, ct);

        Assert.Equal(20, answer.Payload.Length);
        Assert.True(transport.IsConnected);
    }

    [Theory]
    [MemberData(nameof(EveryTransportAndMode))]
    public async Task AConnectionNothingWaitsOnStays(SurgewaveTransportType type, bool pipelining)
    {
        ConnectionLossTests.SkipWithout(type);
        var ct = TestContext.Current.CancellationToken;
        await using var server = await DroppingNativeServer.StartAsync(type, ct);
        await using var transport = await ConnectionLossTests.ConnectAsync(type, server.Port, pipelining, TimeSpan.FromMilliseconds(200));

        await Task.Delay(TimeSpan.FromSeconds(1), ct);

        Assert.True(transport.IsConnected);
        Assert.False(server.HasReadAsync(1).IsCompleted, "a ping was sent for nobody");
    }

    /// <summary>A subscription has no request in flight; what it waits for is the next push.</summary>
    [Theory]
    [MemberData(nameof(EveryTransport))]
    public async Task ASubscriptionCountsAsWaiting(SurgewaveTransportType type)
    {
        ConnectionLossTests.SkipWithout(type);
        var ct = TestContext.Current.CancellationToken;
        await using var server = await DroppingNativeServer.StartAsync(type, ct);
        await using var transport = await ConnectionLossTests.ConnectAsync(type, server.Port, pipelining: true, Silence);
        transport.RegisterPushHandler(SurgewaveOpCode.FetchResponse, static (_, _) => Task.CompletedTask);

        Assert.Contains("did not answer", (await transport.ConnectionEnded.WaitAsync(Bound, ct)).Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// The answer to another request was reported as an InvalidOperationException and left the connection standing, out
    /// of step for every request to come.
    /// </summary>
    [Theory]
    [MemberData(nameof(EveryTransport))]
    public async Task AnAnswerToAnotherRequestEndsAOneAtATimeConnection(SurgewaveTransportType type)
    {
        ConnectionLossTests.SkipWithout(type);
        var ct = TestContext.Current.CancellationToken;
        await using var server = await DroppingNativeServer.StartAsync(type, ct);
        server.OnRequest = request => server.WriteAsync(request.RequestId + 7, request.OpCode, []);
        await using var transport = await ConnectionLossTests.ConnectAsync(type, server.Port, pipelining: false);

        var failure = await Assert.ThrowsAnyAsync<IOException>(
            () => transport.SendRequestAsync(SurgewaveOpCode.Fetch, new byte[8], compress: false, ct).AsTask().WaitAsync(Bound, ct));

        Assert.Contains("answered request 8", failure.Message, StringComparison.Ordinal);
        Assert.False(transport.IsConnected);
        await Assert.ThrowsAnyAsync<IOException>(
            () => transport.SendRequestAsync(SurgewaveOpCode.Fetch, new byte[8], compress: false, ct).AsTask().WaitAsync(Bound, ct));
    }

    /// <summary>
    /// Every pushed frame was a task of its own: they could overtake each other, and the last came after the end.
    /// </summary>
    [Theory]
    [MemberData(nameof(EveryTransport))]
    public async Task PushedFramesAreHandedOnInOrderAndBeforeTheEnd(SurgewaveTransportType type)
    {
        ConnectionLossTests.SkipWithout(type);
        const int frames = 500;
        var ct = TestContext.Current.CancellationToken;
        await using var server = await DroppingNativeServer.StartAsync(type, ct);
        await using var transport = await ConnectionLossTests.ConnectAsync(type, server.Port, pipelining: true);
        var seen = new List<int>();
        transport.RegisterPushHandler(SurgewaveOpCode.FetchResponse, (_, payload) =>
        {
            var frame = BitConverter.ToInt32(payload.Span);
            seen.Add(frame);
            return frame == 7 ? throw new InvalidOperationException("a handler that fails") : Task.CompletedTask;
        });

        var request = transport.SendRequestAsync(SurgewaveOpCode.Subscribe, new byte[8], compress: false, ct).AsTask();
        await server.HasReadAsync(1).WaitAsync(Bound, ct);
        for (var i = 0; i < frames; i++)
            await server.WriteAsync(0, SurgewaveOpCode.FetchResponse, BitConverter.GetBytes(i));
        await server.DropAsync(ConnectionDrop.Closed);

        await Assert.ThrowsAnyAsync<IOException>(() => request.WaitAsync(Bound, ct));
        Assert.Equal(Enumerable.Range(0, frames), seen);
    }

    [Theory]
    [MemberData(nameof(EveryTransport))]
    public async Task SubscribingNeedsAPipelinedConnection(SurgewaveTransportType type)
    {
        ConnectionLossTests.SkipWithout(type);
        await using var server = await DroppingNativeServer.StartAsync(type, TestContext.Current.CancellationToken);
        await using var transport = await ConnectionLossTests.ConnectAsync(type, server.Port, pipelining: false);

        var refused = Assert.Throws<NotSupportedException>(
            () => transport.RegisterPushHandler(SurgewaveOpCode.FetchResponse, static (_, _) => Task.CompletedTask));
        Assert.Contains("pipelin", refused.Message, StringComparison.Ordinal);
    }

    /// <summary>
    /// A transport disposed while frames keep arriving finds its reader between two of them as often as in one. The
    /// request that waits fails either way.
    /// </summary>
    [Theory]
    [MemberData(nameof(EveryTransport))]
    public async Task ARequestWaitingWhileFramesKeepArrivingFailsWhenTheTransportIsDisposed(SurgewaveTransportType type)
    {
        ConnectionLossTests.SkipWithout(type);
        var ct = TestContext.Current.CancellationToken;

        for (var round = 0; round < 10; round++)
        {
            await using var server = await DroppingNativeServer.StartAsync(type, ct);
            var transport = await ConnectionLossTests.ConnectAsync(type, server.Port, pipelining: true);
            var arrived = 0;
            var flowing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            transport.RegisterPushHandler(SurgewaveOpCode.FetchResponse, (_, _) =>
            {
                if (++arrived == 50) flowing.TrySetResult();
                return Task.CompletedTask;
            });

            var request = transport.SendRequestAsync(SurgewaveOpCode.Fetch, new byte[8], compress: false, ct).AsTask();
            await server.HasReadAsync(1).WaitAsync(Bound, ct);
            using var enough = CancellationTokenSource.CreateLinkedTokenSource(ct);
            var pushing = Task.Run(async () =>
            {
                try
                {
                    while (!enough.IsCancellationRequested)
                        await server.WriteAsync(0, SurgewaveOpCode.FetchResponse, new byte[32]);
                }
                catch (Exception ex) when (ex is IOException or SocketException or OperationCanceledException)
                {
                    // The client is gone.
                }
            }, ct);
            await flowing.Task.WaitAsync(Bound, ct);

            await transport.DisposeAsync().AsTask().WaitAsync(Bound, ct);

            await Assert.ThrowsAsync<ObjectDisposedException>(() => request.WaitAsync(Bound, ct));
            await enough.CancelAsync();
            await server.DropAsync(ConnectionDrop.Closed);
            await pushing.WaitAsync(Bound, ct);
        }
    }

    /// <summary>
    /// The keep-alive of a QUIC connection, whose settings cannot be read back: an idle one lasts longer than its
    /// idle timeout, and one whose datagrams stop arriving, as those of a host that lost its power, ends.
    /// </summary>
    [Fact]
    public async Task AQuicConnectionIsKeptWhileTheBrokerIsThereAndEndsWhenItVanishesWithoutAWord()
    {
        ConnectionLossTests.SkipWithout(SurgewaveTransportType.Quic);
        var ct = TestContext.Current.CancellationToken;
        await using var server = await DroppingNativeServer.StartAsync(SurgewaveTransportType.Quic, ct);
        await using var proxy = new LossyUdpProxy(FreeUdpPort(), server.Port, dropRate: 0, latencyMs: 0);
        _ = proxy.Start();

        // An idle timeout of four times this.
        var keepAlive = TimeSpan.FromMilliseconds(500);
        await using var transport = await ConnectionLossTests.ConnectAsync(
            SurgewaveTransportType.Quic, proxy.ListenPort, pipelining: true, keepAlive: keepAlive);
        await Task.Delay(keepAlive * 8, ct);
        Assert.True(transport.IsConnected, "an idle connection ended with its broker there");

        var request = transport.SendRequestAsync(SurgewaveOpCode.Fetch, new byte[8], compress: false, ct).AsTask();
        await server.HasReadAsync(1).WaitAsync(Bound, ct);
        proxy.DropRate = 1;

        var failure = await Assert.ThrowsAnyAsync<IOException>(() => request.WaitAsync(Bound, ct));
        Assert.Contains("connection", failure.Message, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("did not answer", failure.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void ATimeoutHasToBePositive()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => new ResponseWatch(TimeSpan.Zero));
        Assert.False(new ResponseWatch(Timeout.InfiniteTimeSpan).IsEnabled);
    }

    private static int FreeUdpPort()
    {
        using var probe = new Socket(AddressFamily.InterNetwork, SocketType.Dgram, ProtocolType.Udp);
        probe.Bind(new IPEndPoint(IPAddress.Loopback, 0));
        return ((IPEndPoint)probe.LocalEndPoint!).Port;
    }
}
