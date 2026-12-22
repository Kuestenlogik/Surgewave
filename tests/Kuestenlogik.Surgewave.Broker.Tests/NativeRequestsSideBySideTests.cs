using Kuestenlogik.Surgewave.Client.Native;
using Kuestenlogik.Surgewave.Client.Native.Commands;
using Kuestenlogik.Surgewave.Client.Native.Operations.ConsumerGroups;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Runtime;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests;

/// <summary>
/// A request that waits, a fetch for records or a join for the group's other members, does not hold up the requests
/// read behind it on its connection (#308, #310).
/// </summary>
/// <remarks>
/// A connection's requests used to be carried out strictly in turn, so a commit sent behind a fetch was answered when
/// the fetch's wait was over: up to five seconds with the client's default, for a consumer that had cancelled the
/// fetch and was being disposed. The fetch here asks for a wait far longer than the test's bound, on a topic nothing
/// is produced to, so what is answered within the bound was not answered because the wait ran out.
/// </remarks>
public sealed class NativeRequestsSideBySideTests(NativeRequestsSideBySideTests.RunningBroker broker)
    : IClassFixture<NativeRequestsSideBySideTests.RunningBroker>
{
    private const int LongPollMs = 120_000;
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(20);

    [Fact]
    public async Task ARequestBehindAWaitingFetchIsAnswered_AndTheFetchGoesOnWaiting()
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

        Assert.False(fetch.IsCompleted);
        await client.Messaging.SendAsync(topic, 0, key: null, "arrived"u8.ToArray(), cancellationToken: ct).WaitAsync(Bound, ct);
        var fetched = await fetch.WaitAsync(Bound, ct);
        Assert.Single(fetched.Messages);
    }

    /// <summary>What a client with several partitions on one connection sends: each of the fetches is willing to wait.</summary>
    [Fact]
    public async Task AFetchBehindAWaitingFetchGetsItsRecords()
    {
        var ct = TestContext.Current.CancellationToken;
        var topic = $"two-{Guid.NewGuid():N}";
        await using var client = new SurgewaveNativeClient("127.0.0.1", broker.Port);
        await client.ConnectAsync(ct);
        await client.Topics.CreateAsync(topic, 2, cancellationToken: ct).WaitAsync(Bound, ct);
        await client.Messaging.SendAsync(topic, 1, key: null, "there"u8.ToArray(), cancellationToken: ct).WaitAsync(Bound, ct);

        var idle = client.Messaging.ReceiveAsync(topic, 0, offset: 0, maxWaitMs: LongPollMs, cancellationToken: ct);
        var fetched = await client.Messaging.ReceiveAsync(topic, 1, offset: 0, maxWaitMs: LongPollMs, cancellationToken: ct).WaitAsync(Bound, ct);

        Assert.Single(fetched.Messages);
        Assert.False(idle.IsCompleted);
    }

    /// <summary>Both members on one connection: the second's join waits for the first's, which is sent behind it.</summary>
    [Fact]
    public async Task TwoMembersOfAGroupRebalanceOverOneConnection()
    {
        var ct = TestContext.Current.CancellationToken;
        var group = $"group-{Guid.NewGuid():N}";
        await using var client = new SurgewaveNativeClient("127.0.0.1", broker.Port);
        await client.ConnectAsync(ct);
        Task<JoinGroupResponse> Join(string? memberId) => client.Groups
            .JoinAsync(group, memberId, "test", "consumer", 30_000, 60_000, [("range", [])], ct);

        var first = await Join(null).WaitAsync(Bound, ct);
        await client.Groups.SyncAsync(group, first.MemberId, first.GenerationId, [(first.MemberId, [1])], ct).WaitAsync(Bound, ct);

        var joining = Join(null);
        var leader = await Join(first.MemberId).WaitAsync(Bound, ct);
        var follower = await joining.WaitAsync(Bound, ct);
        Assert.Equal(2, leader.Members.Count);

        var syncing = client.Groups.SyncAsync(group, follower.MemberId, follower.GenerationId, [], ct);
        await client.Groups.SyncAsync(group, leader.MemberId, leader.GenerationId,
            [(leader.MemberId, [1]), (follower.MemberId, [2])], ct).WaitAsync(Bound, ct);
        Assert.Equal([2], (await syncing.WaitAsync(Bound, ct)).Assignment);
    }

    /// <summary>A stopping broker answers what waits instead of waiting with it.</summary>
    [Fact]
    public async Task AStoppingBrokerEndsTheWaits()
    {
        var ct = TestContext.Current.CancellationToken;
        var own = new RunningBroker();
        await own.InitializeAsync();
        await using var client = new SurgewaveNativeClient("127.0.0.1", own.Port);
        await client.ConnectAsync(ct);
        await client.Topics.CreateAsync("t", 1, cancellationToken: ct).WaitAsync(Bound, ct);
        await client.Groups.JoinAsync("g", null, "test", "consumer", 300_000, 300_000, [("range", [])], ct).WaitAsync(Bound, ct);
        var fetch = client.Messaging.ReceiveAsync("t", 0, offset: 0, maxWaitMs: LongPollMs, cancellationToken: ct);
        var join = client.Groups.JoinAsync("g", null, "test", "consumer", 300_000, 300_000, [("range", [])], ct);
        await client.Topics.ListAsync(ct).WaitAsync(Bound, ct); // the broker has read both

        await own.DisposeAsync().AsTask().WaitAsync(Bound, ct);

        Assert.Empty((await fetch.WaitAsync(Bound, ct)).Messages);
        var refused = await Assert.ThrowsAnyAsync<SurgewaveProtocolException>(() => join.WaitAsync(Bound, ct));
        Assert.Equal(SurgewaveErrorCode.CoordinatorNotAvailable, refused.ErrorCode);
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
        // Produced from another connection, the record is what ends the wait.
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
