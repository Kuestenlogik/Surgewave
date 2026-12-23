using System.Buffers.Binary;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Core.Util;
using Kuestenlogik.Surgewave.Storage.Engine.Memory;
using Kuestenlogik.Surgewave.Testing;
using Kuestenlogik.Surgewave.Transport.Tcp;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Clustering.Tests.Replication;

/// <summary>
/// A leader holds the fetch of a follower it has nothing for, and the follower asks again as soon as it has stored what
/// came. With a pause between the fetches instead, a producer with <c>acks=all</c> waited for the end of two of them:
/// about a second per record in a quiet cluster.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class HeldFetchTests : IAsyncDisposable
{
    private const int Leader = 1;
    private const int Follower = 2;

    /// <summary>Far more than anything here takes that does not wait for the end of a hold.</summary>
    private const int LongMs = 20_000;

    private static readonly TopicPartition Tp = new() { Topic = "held", Partition = 0 };
    private static readonly TcpPeerTransport Transport = new();

    private readonly List<IAsyncDisposable> _started = [];

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public async ValueTask DisposeAsync()
    {
        foreach (var service in Enumerable.Reverse(_started))
            await service.DisposeAsync();
    }

    [Fact]
    public async Task AFetchThatFindsNothingIsAnsweredWhenARecordIsAppended()
    {
        var leader = await LeadAsync();
        await using var follower = await ConnectAsync(leader.Port);
        var time = Stopwatch.StartNew();

        var answer = follower.SendFetchRequestAsync(Ask(offset: 0, LongMs), Ct);
        // The leader has the fetch, and with it the follower's position, before it holds it.
        await UntilAsync(() => leader.Replicas.LogEndOffsets(Tp, Follower) is not null);
        Assert.False(answer.IsCompleted);
        await leader.Log.AppendBatchAsync(Batch(), Ct);

        using var response = await answer;
        Assert.True(response.Topics.Single().Partitions.Single().RecordBatch.Length > 0);
        Assert.True(time.ElapsedMilliseconds < LongMs / 2, $"answered after {time.ElapsedMilliseconds} ms");
    }

    [Fact]
    public async Task AFetchIsHeldNoLongerThanTheFollowerAskedFor()
    {
        var leader = await LeadAsync();
        await using var follower = await ConnectAsync(leader.Port);
        var time = Stopwatch.StartNew();

        using var response = await follower.SendFetchRequestAsync(Ask(offset: 0, maxWaitMs: 300), Ct);

        Assert.Equal(0, response.Topics.Single().Partitions.Single().RecordBatch.Length);
        // A timer may be a tick early.
        Assert.InRange(time.ElapsedMilliseconds, 250, LongMs / 2);
    }

    [Fact]
    public async Task AFollowerHearsAtOnceThatTheBrokerDoesNotLeadThePartition()
    {
        var leader = await LeadAsync();
        await using var follower = await ConnectAsync(leader.Port);
        var time = Stopwatch.StartNew();

        using var response = await follower.SendFetchRequestAsync(Ask(offset: 0, LongMs, partitions: [0, 7]), Ct);

        var partitions = response.Topics.Single().Partitions;
        Assert.Equal((short)ClusterRpcStatus.None, partitions[0].ErrorCode);
        Assert.Equal((short)ClusterRpcStatus.NotLeaderForPartition, partitions[1].ErrorCode);
        Assert.True(time.ElapsedMilliseconds < LongMs / 2, $"answered after {time.ElapsedMilliseconds} ms");
    }

    [Fact]
    public async Task ARecordIsCommittedWithoutWaitingForTheEndOfAFetch()
    {
        var leader = await LeadAsync();
        PartitionStateSetup.Place(leader.State, Tp, Leader, replicas: [Leader, Follower], isr: [Leader, Follower]);
        await using var follower = await FollowAsync(leader.Port, waitMs: LongMs);
        await UntilAsync(() => leader.Replicas.LogEndOffsets(Tp, Follower) is not null);
        var time = Stopwatch.StartNew();

        for (var record = 0; record < 20; record++)
        {
            var committed = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            leader.Replicas.RegisterPendingAck(Tp, record + 1, committed);
            await leader.Log.AppendBatchAsync(Batch(), Ct);
            await committed.Task.WaitAsync(TimeSpan.FromMilliseconds(LongMs), Ct);
        }

        Assert.True(time.ElapsedMilliseconds < LongMs / 2, $"20 records took {time.ElapsedMilliseconds} ms");
        Assert.Equal(20, follower.Log.NextOffset);
    }

    [Fact]
    public async Task ALeaderThatHoldsNothingIsNotAskedWithoutEnd()
    {
        // A broker of an earlier version: it answers at once, whatever wait it was asked for.
        using var leader = new ScriptedLeader(static _ => true);
        await using var follower = await FollowAsync(leader.Port, waitMs: 200);
        await UntilAsync(() => leader.Asked > 0);
        var (before, time) = (leader.Asked, Stopwatch.StartNew());

        await Task.Delay(1000, Ct);

        Assert.InRange(leader.Asked - before, 1, time.ElapsedMilliseconds / 200 + 1);
    }

    [Fact]
    public async Task ALeaderThatFallsSilentIsAskedAgainOverANewConnection()
    {
        using var leader = new ScriptedLeader(static asked => asked > 1);
        await using var follower = await FollowAsync(leader.Port, waitMs: 50, answerWithin: TimeSpan.FromMilliseconds(200));

        await UntilAsync(() => leader.Asked > 2);
        Assert.Equal(2, leader.Connections);
    }

    [Fact]
    public async Task WhatTheLeaderOfBeforeSendsIsNotStored()
    {
        var before = await LeadAsync();
        await using var follower = await FollowAsync(before.Port, waitMs: 2000);
        await UntilAsync(() => before.Replicas.LogEndOffsets(Tp, Follower) is not null);

        // The partition goes to a broker this one does not know yet, while its fetch stands at the one before.
        follower.Fetcher.StartFetching(Tp, leaderId: 3);
        await before.Log.AppendBatchAsync(Batch(), Ct);
        // The fetches from the leader of before end with that answer: nothing is left to ask it for.
        await follower.Fetcher.FetchesFrom(Leader).WaitAsync(TimeSpan.FromMilliseconds(LongMs / 2), Ct);

        Assert.Equal(0, follower.Log.NextOffset);
    }

    private sealed record LeadingBroker(ClusterState State, ReplicaManager Replicas, IPartitionLog Log, int Port);

    private sealed record FollowingBroker(ReplicaFetcher Fetcher, IPartitionLog Log) : IAsyncDisposable
    {
        public ValueTask DisposeAsync() => Fetcher.DisposeAsync();
    }

    private async Task<LeadingBroker> LeadAsync()
    {
        var config = new ClusteringConfig { BrokerId = Leader, Host = "127.0.0.1", ReplicationPort = 0, ReplicationBindAddress = "127.0.0.1" };
        var (state, logs, replicas) = Broker(config);
        await replicas.BecomeLeaderAsync(Tp, leaderEpoch: 0, Ct);
        var server = new ReplicationServer(NullLogger<ReplicationServer>.Instance, state, logs, replicas, config, Transport);
        _started.Add(server);
        await server.StartAsync(Ct);
        return new LeadingBroker(state, replicas, logs.GetOrCreateLog(Tp), server.BoundEndPoint!.Port);
    }

    private async Task<FollowingBroker> FollowAsync(int leaderPort, int waitMs, TimeSpan? answerWithin = null)
    {
        var config = new ClusteringConfig { BrokerId = Follower, Host = "127.0.0.1", ReplicaFetchWaitMaxMs = waitMs };
        var (state, logs, replicas) = Broker(config);
        state.AddBroker(new BrokerNode { BrokerId = Leader, Host = "127.0.0.1", Port = 9092, ReplicationPort = leaderPort });
        // Not with the replica manager's own fetcher, which it starts for itself.
        await replicas.BecomeFollowerAsync(Tp, Leader, leaderEpoch: 0, Ct);
        var fetcher = new ReplicaFetcher(NullLogger.Instance, state, logs, replicas, config, Transport)
        {
            ResponseTimeout = answerWithin ?? TimeSpan.FromSeconds(30)
        };
        fetcher.StartFetching(Tp, Leader);
        await fetcher.StartAsync(Ct);
        return new FollowingBroker(fetcher, logs.GetOrCreateLog(Tp));
    }

    private (ClusterState State, LogManager Logs, ReplicaManager Replicas) Broker(ClusteringConfig config)
    {
        var state = new ClusterState();
        var logs = new LogManager(
            Path.Combine(Path.GetTempPath(), $"surgewave-held-fetch-{Guid.NewGuid():N}"), new MemoryLogSegmentFactory());
        var replicas = new ReplicaManager(NullLogger<ReplicaManager>.Instance, state, logs, config, Transport);
        _started.Add(replicas);
        return (state, logs, replicas);
    }

    private static async Task<LeaderConnection> ConnectAsync(int port)
    {
        var connection = new LeaderConnection(
            new BrokerNode { BrokerId = Leader, Host = "127.0.0.1", Port = 9092, ReplicationPort = port }, Transport, NullLogger.Instance);
        await connection.ConnectAsync(Ct);
        return connection;
    }

    private static ReplicaFetchRequest Ask(long offset, int maxWaitMs, int[]? partitions = null) => new()
    {
        ReplicaId = Follower,
        MaxWaitMs = maxWaitMs,
        MinBytes = 1,
        MaxBytes = 1 << 20,
        Topics =
        [
            new()
            {
                Topic = Tp.Topic,
                Partitions = [.. (partitions ?? [0]).Select(p => new ReplicaFetchRequest.PartitionData
                {
                    Partition = p, FetchOffset = offset, PartitionMaxBytes = 1 << 20
                })]
            }
        ]
    };

    private static async Task UntilAsync(Func<bool> reached)
    {
        using var enough = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        enough.CancelAfter(LongMs / 2);
        while (!reached())
            await Task.Delay(10, enough.Token);
    }

    /// <summary>A record batch of one record, of which only the header is looked at.</summary>
    private static byte[] Batch()
    {
        var batch = new byte[80];
        BinaryPrimitives.WriteInt32BigEndian(batch.AsSpan(8), batch.Length - 12);
        batch[16] = 2; // magic
        BinaryPrimitives.WriteInt64BigEndian(batch.AsSpan(43), -1); // producer id
        BinaryPrimitives.WriteInt32BigEndian(batch.AsSpan(57), 1); // records
        BinaryPrimitives.WriteUInt32BigEndian(batch.AsSpan(17), Crc32C.Compute(batch.AsSpan(21)));
        return batch;
    }

    /// <summary>A leader that has nothing, and answers so at once or not at all.</summary>
    private sealed class ScriptedLeader : IDisposable
    {
        private readonly TcpListener _listener = new(IPAddress.Loopback, 0);
        private readonly Func<int, bool> _answers;
        private int _asked;
        private int _connections;

        public ScriptedLeader(Func<int, bool> answers)
        {
            _answers = answers;
            _listener.Start();
            _ = AcceptAsync();
        }

        public int Port => ((IPEndPoint)_listener.LocalEndpoint).Port;

        public int Asked => Volatile.Read(ref _asked);

        public int Connections => Volatile.Read(ref _connections);

        public void Dispose() => _listener.Dispose();

        private async Task AcceptAsync()
        {
            try
            {
                while (true)
                {
                    var client = await _listener.AcceptTcpClientAsync();
                    Interlocked.Increment(ref _connections);
                    _ = ServeAsync(client);
                }
            }
            catch (Exception e) when (e is SocketException or ObjectDisposedException)
            {
            }
        }

        private async Task ServeAsync(TcpClient client)
        {
            using (client)
            {
                var stream = client.GetStream();
                try
                {
                    while (true)
                    {
                        var size = new byte[4];
                        await stream.ReadExactlyAsync(size);
                        var request = new byte[BinaryPrimitives.ReadInt32BigEndian(size)];
                        await stream.ReadExactlyAsync(request);
                        if (!_answers(Interlocked.Increment(ref _asked)))
                            continue;

                        // The correlation id, no throttling, no error, no session and no topics.
                        var answer = new byte[4 + 18];
                        BinaryPrimitives.WriteInt32BigEndian(answer, 18);
                        request.AsSpan(4, 4).CopyTo(answer.AsSpan(4));
                        await stream.WriteAsync(answer);
                    }
                }
                catch (IOException)
                {
                }
            }
        }
    }
}
