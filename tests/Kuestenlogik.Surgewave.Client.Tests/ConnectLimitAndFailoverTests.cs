using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using Kuestenlogik.Surgewave.Client.Native;
using Kuestenlogik.Surgewave.Client.Tests.Fakes;
using Kuestenlogik.Surgewave.Protocol.Native;
using Xunit;
using Answer = Kuestenlogik.Surgewave.Client.Tests.Fakes.ScriptedNativeServer.Answer;

namespace Kuestenlogik.Surgewave.Client.Tests;

/// <summary>
/// How long a client tries for a connection (#241), and which broker of its bootstrap list it gets one from (#43).
/// </summary>
public sealed class ConnectLimitAndFailoverTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan Limit = TimeSpan.FromMilliseconds(300);

    [Fact]
    public async Task AnUnreachableBrokerIsGivenUpAtTheLimitWithAnExceptionOfItsOwn()
    {
        var ct = TestContext.Current.CancellationToken;
        var bootstrap = $"127.0.0.1:{UnusedPort()}";
        await using var client = new SurgewaveNativeClient(bootstrap) { ConnectTimeout = Limit };

        var failure = await Assert.ThrowsAsync<BrokerUnreachableException>(() => client.ConnectAsync(ct).WaitAsync(Bound, ct));

        Assert.Equal(bootstrap, Assert.Single(failure.Brokers).ToString());
        Assert.Contains(bootstrap, failure.Message, StringComparison.Ordinal);
        Assert.IsType<SocketException>(failure.InnerException);
    }

    /// <summary>Something that takes the connection and never answers is no broker either.</summary>
    [Fact]
    public async Task ABrokerThatNeverAnswersIsGivenUpAtTheLimit()
    {
        var ct = TestContext.Current.CancellationToken;
        using var silent = new TcpListener(IPAddress.Loopback, 0);
        silent.Start();
        await using var client = new SurgewaveNativeClient($"127.0.0.1:{PortOf(silent)}") { ConnectTimeout = Limit };

        await Assert.ThrowsAsync<BrokerUnreachableException>(() => client.ConnectAsync(ct).WaitAsync(Bound, ct));
    }

    [Fact]
    public async Task TheLimitIsAnOptionOfProducerConsumerAndClientBuilder()
    {
        var ct = TestContext.Current.CancellationToken;
        var bootstrap = $"127.0.0.1:{UnusedPort()}";
        var ms = (int)Limit.TotalMilliseconds;

        await using var producer = new SurgewaveProducer<string, string>(o =>
        {
            o.BootstrapServers = bootstrap;
            o.ConnectTimeoutMs = ms;
        });
        await Assert.ThrowsAsync<BrokerUnreachableException>(() => producer.ProduceAsync("t", "k", "v", ct).WaitAsync(Bound, ct));

        await using var consumer = new SurgewaveConsumer<string, string>(o =>
        {
            o.BootstrapServers = bootstrap;
            o.ConnectTimeoutMs = ms;
        });
        consumer.Assign("t", 0);
        await Assert.ThrowsAsync<BrokerUnreachableException>(() => consumer.ConsumeAsync(ct).WaitAsync(Bound, ct));

        await Assert.ThrowsAsync<BrokerUnreachableException>(() =>
            SurgewaveClient.Create(bootstrap).UseSurgewaveProtocol().WithConnectTimeout(Limit).BuildAsync(ct).WaitAsync(Bound, ct));

        // Where nothing listens there is no protocol to detect.
        await Assert.ThrowsAsync<BrokerUnreachableException>(() =>
            SurgewaveClient.Create(bootstrap).WithConnectTimeout(Limit).BuildAsync(ct).WaitAsync(Bound, ct));
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    [InlineData(3_600_001)]
    public void ALimitThatIsNoneIsRefused(int timeoutMs)
    {
        Assert.Throws<InvalidConfigurationException>(() => new SurgewaveProducer<string, string>(o =>
        {
            o.BootstrapServers = "127.0.0.1:9092";
            o.ConnectTimeoutMs = timeoutMs;
        }));
        Assert.Throws<InvalidConfigurationException>(() => new SurgewaveConsumer<string, string>(o =>
        {
            o.BootstrapServers = "127.0.0.1:9092";
            o.ConnectTimeoutMs = timeoutMs;
        }));
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            SurgewaveClient.Create("127.0.0.1:9092").WithConnectTimeout(TimeSpan.FromMilliseconds(timeoutMs)));
    }

    [Fact]
    public async Task ABrokerThatIsNotThereIsSkipped()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var broker = Broker();
        await using var client = new SurgewaveNativeClient($"127.0.0.1:{UnusedPort()}, 127.0.0.1:{broker.Port}");
        var started = Stopwatch.GetTimestamp();

        await client.ConnectAsync(ct).WaitAsync(Bound, ct);
        await client.Messaging.PingAsync(ct).WaitAsync(Bound, ct);

        // Without the wait between two attempts, which is a second.
        Assert.True(Stopwatch.GetElapsedTime(started) < TimeSpan.FromSeconds(1));
    }

    [Fact]
    public async Task ARequestAfterTheConnectionWasLostGoesToTheNextBroker()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var first = Broker();
        await using var second = Broker();
        await using var client = new SurgewaveNativeClient($"127.0.0.1:{first.Port},127.0.0.1:{second.Port}") { AutoReconnect = true };
        await client.ConnectAsync(ct).WaitAsync(Bound, ct);
        await client.Messaging.PingAsync(ct).WaitAsync(Bound, ct);

        await first.CloseConnectionAsync();
        await client.ConnectionEnded.WaitAsync(Bound, ct);

        // Side by side: they share the one new connection.
        await Task.WhenAll(Enumerable.Range(0, 8).Select(_ => client.Messaging.PingAsync(ct).WaitAsync(Bound, ct)));
        Assert.Equal(1, first.Requests);
        Assert.Equal(8, second.Requests);
    }

    [Fact]
    public async Task ConnectAsyncAfterTheConnectionWasLostConnectsAgain()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var first = Broker();
        await using var second = Broker();
        await using var client = new SurgewaveNativeClient($"127.0.0.1:{first.Port},127.0.0.1:{second.Port}");
        await client.ConnectAsync(ct).WaitAsync(Bound, ct);
        await client.ConnectAsync(ct).WaitAsync(Bound, ct); // connected already: stays where it is
        await client.Messaging.PingAsync(ct).WaitAsync(Bound, ct);
        Assert.Equal(1, first.Requests);

        await first.CloseConnectionAsync();
        await client.ConnectionEnded.WaitAsync(Bound, ct);
        await Assert.ThrowsAnyAsync<IOException>(() => client.Messaging.PingAsync(ct).WaitAsync(Bound, ct));

        await client.ConnectAsync(ct).WaitAsync(Bound, ct);
        await client.Messaging.PingAsync(ct).WaitAsync(Bound, ct);
        Assert.Equal(1, second.Requests);
    }

    /// <summary>
    /// The consumer fetches from the broker it is connected to; when that one goes, it fetches from the next.
    /// </summary>
    [Fact]
    public async Task AConsumerWhoseBrokerGoesReconnectsToTheNext()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var first = Broker();
        await using var second = Broker();
        await using var consumer = await SurgewaveConsumer<string, string>.CreateAsync(o =>
        {
            o.BootstrapServers = $"127.0.0.1:{first.Port},127.0.0.1:{second.Port}";
            o.ReconnectBackoffMs = 1;
        }, cancellationToken: ct);
        var reconnected = 0;
        consumer.Reconnected += (_, _) => reconnected++;
        consumer.Assign("t", 0);

        await first.CloseConnectionAsync();
        await consumer.ConsumeAsync(TimeSpan.FromMilliseconds(100), ct).WaitAsync(Bound, ct);

        Assert.Equal(1, reconnected);
        Assert.True(second.Requests > 0);
    }

    [Fact]
    public async Task DisposingAClientEndsTheConnectionItIsMaking()
    {
        var ct = TestContext.Current.CancellationToken;
        var client = new SurgewaveNativeClient($"127.0.0.1:{UnusedPort()}");
        var connecting = client.ConnectAsync(ct);

        await client.DisposeAsync().AsTask().WaitAsync(Bound, ct);

        await Assert.ThrowsAsync<ObjectDisposedException>(() => connecting.WaitAsync(Bound, ct));
        await Assert.ThrowsAsync<ObjectDisposedException>(() => client.ConnectAsync(ct));
    }

    private static ScriptedNativeServer Broker() => new(request => Answer.Ok(request.OpCode, new byte[64]));

    private static int PortOf(TcpListener listener) => ((IPEndPoint)listener.LocalEndpoint).Port;

    /// <summary>A port nothing listens on: bound, read, released.</summary>
    private static int UnusedPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return PortOf(listener);
    }
}
