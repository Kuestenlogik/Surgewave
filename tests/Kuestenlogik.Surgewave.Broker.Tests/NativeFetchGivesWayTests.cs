using Kuestenlogik.Surgewave.Client.Native;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Runtime;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests;

/// <summary>
/// A fetch that waits for data gives way to the request read behind it on its connection (#308).
/// </summary>
/// <remarks>
/// A connection's requests are carried out in turn, so a commit sent behind a fetch was answered when the fetch's
/// wait was over: up to five seconds with the client's default, for a consumer that had cancelled the fetch and was
/// being disposed. The fetch here asks for a wait far longer than the test's bound, on a topic nothing is produced
/// to, so what is answered within the bound was not answered because the wait ran out.
/// </remarks>
public sealed class NativeFetchGivesWayTests(NativeFetchGivesWayTests.RunningBroker broker)
    : IClassFixture<NativeFetchGivesWayTests.RunningBroker>
{
    private const int LongPollMs = 120_000;
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(20);

    [Fact]
    public async Task ARequestBehindAWaitingFetchIsAnswered_AndTheFetchWithNothing()
    {
        var ct = TestContext.Current.CancellationToken;
        var topic = $"idle-{Guid.NewGuid():N}";
        await using var client = new SurgewaveNativeClient("127.0.0.1", broker.Port);
        await client.ConnectAsync(ct);
        await client.Topics.CreateAsync(topic, 1, cancellationToken: ct).WaitAsync(Bound, ct);

        var fetch = client.Messaging.ReceiveAsync(topic, 0, offset: 0, maxWaitMs: LongPollMs, cancellationToken: ct);

        // What a consumer sends when it is disposed: on the same connection, behind the fetch.
        var topics = await client.Topics.ListAsync(ct).WaitAsync(Bound, ct);
        Assert.Contains(topics, t => t.Name == topic);

        var fetched = await fetch.WaitAsync(Bound, ct);
        Assert.Empty(fetched.Messages);
    }

    [Fact]
    public async Task AFetchCancelledByItsClientDoesNotHoldUpTheNextRequest()
    {
        var ct = TestContext.Current.CancellationToken;
        var topic = $"idle-{Guid.NewGuid():N}";
        await using var client = new SurgewaveNativeClient("127.0.0.1", broker.Port);
        await client.ConnectAsync(ct);
        await client.Topics.CreateAsync(topic, 1, cancellationToken: ct).WaitAsync(Bound, ct);

        using var cancelled = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var fetch = client.Messaging.ReceiveAsync(topic, 0, offset: 0, maxWaitMs: LongPollMs, cancellationToken: cancelled.Token);
        await cancelled.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => fetch.WaitAsync(Bound, ct));

        // The broker still has the fetch; the client has stopped waiting for it and goes on.
        var topics = await client.Topics.ListAsync(ct).WaitAsync(Bound, ct);
        Assert.Contains(topics, t => t.Name == topic);
    }

    [Fact]
    public async Task AFetchStillWaitsForDataWhileNothingElseIsAsked()
    {
        // The other half: giving way to a request is not giving up the wait. Produced from another connection,
        // the record is what ends it.
        var ct = TestContext.Current.CancellationToken;
        var topic = $"awaited-{Guid.NewGuid():N}";
        await using var consumer = new SurgewaveNativeClient("127.0.0.1", broker.Port);
        await using var producer = new SurgewaveNativeClient("127.0.0.1", broker.Port);
        await consumer.ConnectAsync(ct);
        await producer.ConnectAsync(ct);
        await producer.Topics.CreateAsync(topic, 1, cancellationToken: ct).WaitAsync(Bound, ct);

        var fetch = consumer.Messaging.ReceiveAsync(topic, 0, offset: 0, maxWaitMs: LongPollMs, cancellationToken: ct);
        await producer.Messaging.SendAsync(topic, 0, key: null, "arrived"u8.ToArray(), cancellationToken: ct).WaitAsync(Bound, ct);

        var fetched = await fetch.WaitAsync(Bound, ct);
        Assert.Single(fetched.Messages);
    }

    public sealed class RunningBroker : IAsyncLifetime
    {
        private SurgewaveRuntime? _runtime;

        public int Port => _runtime!.Port;

        public async ValueTask InitializeAsync()
        {
            _runtime = await SurgewaveRuntime.CreateBuilder()
                .WithPort(0)
                .WithStorageEngine(StorageEngines.Memory)
                .Build()
                .StartAsync();
        }

        public async ValueTask DisposeAsync()
        {
            if (_runtime is not null)
                await _runtime.DisposeAsync();
        }
    }
}
