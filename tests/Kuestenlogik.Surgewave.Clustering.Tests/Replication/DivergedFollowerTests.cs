using System.Text;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Storage.Engine.FileSystem;
using Kuestenlogik.Surgewave.Testing;
using Kuestenlogik.Surgewave.Transport.Tcp;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Clustering.Tests.Replication;

/// <summary>
/// A broker that led a partition and comes back as a follower holds what the new leader holds (KIP-101): records it had
/// not replicated when it failed are dropped, and not kept in the place of those the new leader wrote there.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class DivergedFollowerTests : IAsyncDisposable
{
    private const int A = 1;
    private const int B = 2;

    private static readonly TopicPartition Tp = new() { Topic = "diverged", Partition = 0 };
    private static readonly TcpPeerTransport Transport = new();
    private static readonly RecordBatchSerializer Serializer = new(NullLogger<RecordBatchSerializer>.Instance);

    private readonly List<IAsyncDisposable> _started = [];
    private readonly List<LogManager> _logs = [];
    private readonly string _directory = Directory.CreateTempSubdirectory("surgewave-diverged-").FullName;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public async ValueTask DisposeAsync()
    {
        foreach (var service in Enumerable.Reverse(_started))
            await service.DisposeAsync();
        _logs.ForEach(l => l.Dispose());
        Directory.Delete(_directory, recursive: true);
    }

    [Fact]
    public async Task RecordsTheNewLeaderNeverHadAreDropped()
    {
        await using var pair = await StartAsync();
        await pair.LeadAsync(A, epoch: 1);
        await AppendAsync(pair.LogOf(A), "a0", "a1");
        await pair.SameAsync("a0", "a1");

        // A writes two more, which B does not get, and fails. B takes over and writes others at the same offsets.
        await pair.StopFollowingAsync(B);
        await AppendAsync(pair.LogOf(A), "lost2", "lost3");
        await pair.LeadAsync(B, epoch: 2);
        await AppendAsync(pair.LogOf(B), "b2", "b3", "b4");

        await pair.SameAsync("a0", "a1", "b2", "b3", "b4");
    }

    [Fact]
    public async Task AFollowerKnowsHowFarTheReplicasAre()
    {
        await using var pair = await StartAsync();
        await pair.LeadAsync(A, epoch: 1);
        await AppendAsync(pair.LogOf(A), "a0", "a1");
        await pair.SameAsync("a0", "a1");

        await UntilAsync(() => pair.LogOf(B).HighWatermark == 2);
        await AppendAsync(pair.LogOf(A), "a2");
        await UntilAsync(() => pair.LogOf(A).HighWatermark == 3 && pair.LogOf(B).HighWatermark == 3);
    }

    [Fact]
    public async Task ALongerLogIsCutToTheNewLeaders()
    {
        await using var pair = await StartAsync();
        await pair.LeadAsync(A, epoch: 1);
        await AppendAsync(pair.LogOf(A), "a0");
        await pair.SameAsync("a0");

        await pair.StopFollowingAsync(B);
        await AppendAsync(pair.LogOf(A), "lost1", "lost2", "lost3");
        await pair.LeadAsync(B, epoch: 2);

        await pair.SameAsync("a0");
        await AppendAsync(pair.LogOf(B), "b1");
        await pair.SameAsync("a0", "b1");
    }

    [Fact]
    public async Task LogsThatPartedMoreThanOnceAreBroughtTogether()
    {
        await using var pair = await StartAsync();
        await pair.LeadAsync(A, epoch: 1);
        await AppendAsync(pair.LogOf(A), "a0", "a1");
        await pair.SameAsync("a0", "a1");

        // Each leads twice, and the other does not see it.
        await pair.StopFollowingAsync(B);
        await AppendAsync(pair.LogOf(A), "lost2");
        pair.LogOf(B).Lead(2);
        await AppendAsync(pair.LogOf(B), "b2", "b3");
        pair.LogOf(A).Lead(3);
        await AppendAsync(pair.LogOf(A), "lost3", "lost4");
        pair.LogOf(B).Lead(4);
        await AppendAsync(pair.LogOf(B), "b4");
        await pair.LeadAsync(B, epoch: 5);
        await AppendAsync(pair.LogOf(B), "b5");

        await pair.SameAsync("a0", "a1", "b2", "b3", "b4", "b5");
    }

    [Fact]
    public async Task AFollowerWithoutRecordsStartsWhereTheLeadersLogDoes()
    {
        await using var pair = await StartAsync();
        await AppendAsync(pair.LogOf(A), "gone0", "gone1", "a2", "a3");
        ((PartitionLog)pair.LogOf(A)).DeleteRecordsToOffset(2);

        await pair.LeadAsync(A, epoch: 1);

        await UntilAsync(() => pair.LogOf(B).NextOffset == 4);
        Assert.Equal(2, pair.LogOf(B).LogStartOffset);
        Assert.Equal(["a2", "a3"], await ReadAsync(pair.LogOf(B)));
    }

    [Fact]
    public async Task WhatWasDeletedAtTheLeaderIsDeletedAtTheFollower()
    {
        await using var pair = await StartAsync();
        await pair.LeadAsync(A, epoch: 1);
        await AppendAsync(pair.LogOf(A), "a0", "a1", "a2");
        await pair.SameAsync("a0", "a1", "a2");

        ((PartitionLog)pair.LogOf(A)).DeleteRecordsToOffset(2);

        await UntilAsync(() => pair.LogOf(B).LogStartOffset == 2);
        await AppendAsync(pair.LogOf(A), "a3");
        await pair.SameAsync("a2", "a3");
    }

    [Fact]
    public async Task TheRecordsOfAnEarlierVersionStay()
    {
        await using var pair = await StartAsync();
        // Written before leaders were noted, and not told apart by anything.
        await AppendAsync(pair.LogOf(A), "a0", "a1", "a2");
        await AppendAsync(pair.LogOf(B), "a0", "a1");

        await pair.LeadAsync(A, epoch: 4);
        await AppendAsync(pair.LogOf(A), "a3");

        await pair.SameAsync("a0", "a1", "a2", "a3");
    }

    private async Task<Pair> StartAsync() => new(await StartBrokerAsync(A), await StartBrokerAsync(B));

    private async Task<Broker> StartBrokerAsync(int id)
    {
        var config = new ClusteringConfig
        {
            BrokerId = id, Host = "127.0.0.1", ReplicationPort = 0, ReplicationBindAddress = "127.0.0.1", ReplicaFetchWaitMaxMs = 100
        };
        var state = new ClusterState();
        var logs = new LogManager(Path.Combine(_directory, $"broker-{id}"), FileLogSegmentFactory.Create());
        _logs.Add(logs);
        var replicas = new ReplicaManager(NullLogger<ReplicaManager>.Instance, state, logs, config, Transport);
        var server = new ReplicationServer(NullLogger<ReplicationServer>.Instance, state, logs, replicas, config, Transport);
        _started.Add(replicas);
        _started.Add(server);
        await server.StartAsync(Ct);
        await replicas.StartAsync(Ct);
        logs.GetOrCreateLog(Tp);
        return new Broker(id, state, logs, replicas, server.BoundEndPoint!.Port);
    }

    private sealed record Broker(int Id, ClusterState State, LogManager Logs, ReplicaManager Replicas, int Port);

    private sealed class Pair : IAsyncDisposable
    {
        private readonly Broker[] _brokers;

        public Pair(params Broker[] brokers)
        {
            _brokers = brokers;
            foreach (var broker in brokers)
            {
                foreach (var known in brokers)
                    broker.State.AddBroker(new BrokerNode { BrokerId = known.Id, Host = "127.0.0.1", Port = 9092, ReplicationPort = known.Port });
            }
        }

        public IPartitionLog LogOf(int id) => Of(id).Logs.GetLog(Tp)!;

        private Broker Of(int id) => _brokers.Single(b => b.Id == id);

        public async Task LeadAsync(int leader, int epoch)
        {
            foreach (var broker in _brokers)
            {
                PartitionStateSetup.Place(broker.State, Tp, leader, replicas: [A, B], isr: [leader]);
                if (broker.Id == leader)
                    await broker.Replicas.BecomeLeaderAsync(Tp, epoch, Ct);
                else
                    await broker.Replicas.BecomeFollowerAsync(Tp, leader, epoch, Ct);
            }
        }

        public Task StopFollowingAsync(int id)
        {
            Of(id).Replicas.HaveNoLeader(Tp, leaderEpoch: 1);
            return Task.CompletedTask;
        }

        public async Task SameAsync(params string[] values)
        {
            var leader = _brokers.Single(b => b.Replicas.IsLeader(Tp));
            var follower = _brokers.Single(b => b != leader);
            Assert.Equal(values, await ReadAsync(LogOf(leader.Id)));

            string[] held = [];
            for (var attempt = 0; attempt < 500 && !held.SequenceEqual(values); attempt++)
            {
                await Task.Delay(20, Ct);
                held = await ReadAsync(LogOf(follower.Id));
            }

            Assert.Equal(values, held);
            Assert.Equal(LogOf(leader.Id).NextOffset, LogOf(follower.Id).NextOffset);
        }

        public ValueTask DisposeAsync()
        {
            foreach (var broker in _brokers)
                broker.Replicas.StopReplica(Tp);
            return ValueTask.CompletedTask;
        }
    }

    private static async Task AppendAsync(IPartitionLog log, params string[] values)
    {
        foreach (var value in values)
            await log.AppendBatchAsync(BatchOf(value), Ct);
    }

    private static byte[] BatchOf(string value) => Serializer.SerializeMessages(
        [new Message { Offset = 0, Headers = ReadOnlyMemory<byte>.Empty, Key = ReadOnlyMemory<byte>.Empty, Value = Encoding.UTF8.GetBytes(value), Timestamp = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() }]);

    private static async Task<string[]> ReadAsync(IPartitionLog log)
        => [.. LogRecords.From(await log.ReadBatchesAsync(log.LogStartOffset, cancellationToken: Ct), log.LogStartOffset)
            .Select(m => Encoding.UTF8.GetString(m.Value.Span))];

    private static async Task UntilAsync(Func<bool> reached)
    {
        using var enough = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        enough.CancelAfter(TimeSpan.FromSeconds(10));
        while (!reached())
            await Task.Delay(10, enough.Token);
    }
}
