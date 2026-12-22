using System.Buffers.Binary;
using System.Net.Sockets;
using Kuestenlogik.Surgewave.Client.Native;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Runtime;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests;

/// <summary>
/// A broker that stops does not wait for connections that have nothing under way (#256).
/// </summary>
/// <remarks>
/// Its stop waited for the tasks of its connections for the whole shutdown timeout and only then told them to end:
/// a connection that stood idle — a client between two requests, a peer's pooled connection — held every stop for
/// thirty seconds with the default. The broker tells its connections first: none takes a further request, each
/// answers what it has read and ends. The shutdown timeout here is far longer than the test's bound, so a stop
/// within the bound did not run it out.
/// </remarks>
public sealed class BrokerStopsWithIdleConnectionsTests
{
    private const int ShutdownTimeoutSeconds = 300;
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(30);

    private static Task<SurgewaveRuntime> StartBrokerAsync(ILoggerFactory? logging = null)
    {
        var builder = SurgewaveRuntime.CreateBuilder()
            .WithPort(0)
            .WithStorageEngine(StorageEngines.Memory)
            .WithShutdownTimeout(ShutdownTimeoutSeconds);
        if (logging is not null)
            builder = builder.WithLogging(logging);
        return builder.Build().StartAsync();
    }

    [Fact]
    public async Task ABrokerWithAConnectionThatHasSentNothingStops()
    {
        // A port probe, or a client that connected and has not said what it speaks.
        var ct = TestContext.Current.CancellationToken;
        var broker = await StartBrokerAsync();
        using var client = new TcpClient();
        await client.ConnectAsync("127.0.0.1", broker.Port, ct);

        await broker.DisposeAsync().AsTask().WaitAsync(Bound, ct);

        Assert.Equal(0, await client.GetStream().ReadAsync(new byte[1], ct).AsTask().WaitAsync(Bound, ct));
    }

    [Fact]
    public async Task TheEndOfAConnectionByTheBrokersStopIsNotLoggedAsAnError()
    {
        // Each connection that stood when the broker stopped was logged as a client error, and logged after the
        // stop had returned: to a host that had taken its logging down by then (#304).
        var ct = TestContext.Current.CancellationToken;
        var log = new Recording();
        var broker = await StartBrokerAsync(log);
        await using var native = new SurgewaveNativeClient("127.0.0.1", broker.Port);
        await native.ConnectAsync(ct);
        await native.Topics.ListAsync(ct).WaitAsync(Bound, ct);
        using var silent = new TcpClient();
        await silent.ConnectAsync("127.0.0.1", broker.Port, ct);

        await broker.DisposeAsync().AsTask().WaitAsync(Bound, ct);

        // What the stop returns after is everything its connections had to say.
        var afterTheStop = log.Count;
        Assert.DoesNotContain(log.Entries, e => e.Level >= LogLevel.Error);
        Assert.DoesNotContain(log.Entries, e => e.Message.Contains("Client error", StringComparison.Ordinal));
        await native.DisposeAsync();
        silent.Close();
        Assert.Equal(afterTheStop, log.Count);
    }

    /// <summary>A logger factory that keeps what was logged.</summary>
    private sealed class Recording : ILoggerFactory
    {
        private readonly List<(LogLevel Level, string Message)> _entries = [];

        public IReadOnlyList<(LogLevel Level, string Message)> Entries { get { lock (_entries) return [.. _entries]; } }

        public int Count { get { lock (_entries) return _entries.Count; } }

        public ILogger CreateLogger(string categoryName) => new Logger(this);

        public void AddProvider(ILoggerProvider provider) { }

        public void Dispose() { }

        private sealed class Logger(Recording owner) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            {
                lock (owner._entries)
                    owner._entries.Add((logLevel, formatter(state, exception)));
            }
        }
    }

    [Fact]
    public async Task ABrokerWithAnIdleNativeConnectionStops()
    {
        var ct = TestContext.Current.CancellationToken;
        var broker = await StartBrokerAsync();
        await using var client = new SurgewaveNativeClient("127.0.0.1", broker.Port);
        await client.ConnectAsync(ct);
        await client.Topics.ListAsync(ct).WaitAsync(Bound, ct);

        await broker.DisposeAsync().AsTask().WaitAsync(Bound, ct);
    }

    [Fact]
    public async Task ABrokerWithAnIdleKafkaConnectionStops()
    {
        var ct = TestContext.Current.CancellationToken;
        var broker = await StartBrokerAsync();
        using var client = new TcpClient();
        await client.ConnectAsync("127.0.0.1", broker.Port, ct);
        var stream = client.GetStream();

        // One request, answered: ApiVersions v0. The connection then stands as a Kafka client's between two requests.
        byte[] request = [0, 0, 0, 12, 0, 18, 0, 0, 0, 0, 0, 7, 0, 2, (byte)'i', (byte)'d'];
        await stream.WriteAsync(request, ct);
        var size = new byte[4];
        await stream.ReadExactlyAsync(size, ct).AsTask().WaitAsync(Bound, ct);
        await stream.ReadExactlyAsync(new byte[BinaryPrimitives.ReadInt32BigEndian(size)], ct).AsTask().WaitAsync(Bound, ct);

        await broker.DisposeAsync().AsTask().WaitAsync(Bound, ct);

        // And the client is told: the broker closed the connection.
        Assert.Equal(0, await stream.ReadAsync(new byte[1], ct).AsTask().WaitAsync(Bound, ct));
    }

    [Fact]
    public async Task AFetchThatWaitsWhenTheBrokerStopsIsAnsweredBeforeItsConnectionEnds()
    {
        var ct = TestContext.Current.CancellationToken;
        var broker = await StartBrokerAsync();
        var topic = $"idle-{Guid.NewGuid():N}";
        await using var client = new SurgewaveNativeClient("127.0.0.1", broker.Port);
        await client.ConnectAsync(ct);
        await client.Topics.CreateAsync(topic, 1, cancellationToken: ct).WaitAsync(Bound, ct);

        // Asks for a wait far longer than the bound, twice; the answer to a request behind them shows that the broker
        // has read both.
        var fetch = client.Messaging.ReceiveAsync(topic, 0, offset: 0, maxWaitMs: 240_000, cancellationToken: ct);
        var second = client.Messaging.ReceiveAsync(topic, 0, offset: 0, maxWaitMs: 240_000, cancellationToken: ct);
        await client.Topics.ListAsync(ct).WaitAsync(Bound, ct);

        await broker.DisposeAsync().AsTask().WaitAsync(Bound, ct);

        // What the broker had read it answered, with what there was: nothing. Neither was cut off.
        Assert.Empty((await fetch.WaitAsync(Bound, ct)).Messages);
        Assert.Empty((await second.WaitAsync(Bound, ct)).Messages);
    }
}
