using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Kuestenlogik.Surgewave.Broker;
using Kuestenlogik.Surgewave.Client.Native;
using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.Raft;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.IntegrationTests.Fixtures;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Runtime;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Logging;
using Xunit;
using SwTopicPartition = Kuestenlogik.Surgewave.Core.Models.TopicPartition;

namespace Kuestenlogik.Surgewave.IntegrationTests;

/// <summary>
/// The end-to-end scenario behind #92/#93, which unit tests could not reach (#97): a follower
/// catches up over a fetch carrying MANY batches at once, then becomes leader, and a consumer that
/// checks CRCs reads the partition.
///
/// <para><b>Why this needs an E2E test at all.</b> The corruption from #92 — one CRC computed over
/// a concatenation of batches and stamped into the first batch's header — is invisible to the
/// broker that wrote it: read-side CRC validation is off, so the follower serves those bytes
/// happily. It only becomes an error at the far end of the chain, when the follower is promoted and
/// a client with <c>check.crcs</c> enabled reads batch 1. Every link in that chain has to be real
/// for the test to mean anything, which is why this test spends two brokers and a failover.</para>
///
/// <para><b>Two corrections to the issue text</b>, both of which would otherwise make this test
/// pass without proving anything. Confluent.Kafka 2.14.0 defaults <c>check.crcs</c> to
/// <see langword="false"/> (librdkafka's default; the Java client is the one that defaults to true),
/// so <see cref="ConsumerConfig.CheckCrcs"/> is set explicitly below. And there is no
/// <c>CorruptRecordException</c> in this client — a CRC mismatch surfaces as
/// <see cref="ConsumeException"/> with <see cref="ErrorCode.Local_BadMsg"/>, a broker-reported one
/// as <see cref="ErrorCode.InvalidMsg"/>.</para>
/// </summary>
[Trait("Category", TestCategories.Integration)]
public sealed class ReplicationFailoverConsistencyTests : IAsyncLifetime
{
    // Defaults (3s/10s) trip on loaded Linux CI runners — same reasoning as ReplicationTests.
    private const int HeartbeatIntervalMs = 5_000;
    private const int HeartbeatTimeoutMs = 30_000;

    /// <summary>
    /// One awaited produce = one record batch on the leader, so this is also the number of batches
    /// the follower has to ingest from a single fetch. Small enough to stay far below the fetcher's
    /// 1 MB cap, large enough that a single-batch-per-fetch implementation cannot fake it.
    /// </summary>
    private const int MessageCount = 200;

    private readonly ITestOutputHelper _output;
    private readonly ILoggerFactory _loggerFactory;

    /// <summary>
    /// How long the product gets to send a signal the test waits for. A deadline on a handshake, not
    /// a pacing device: each wait ends the moment its signal arrives.
    /// </summary>
    private static readonly TimeSpan SignalDeadline = TimeSpan.FromSeconds(60);

    // What the fetcher published, collected the way a monitoring system would collect it, per
    // partition a test has asked about.
    private readonly ConcurrentDictionary<(string Topic, int Partition), ReplicationFetchWatch> _fetchWatches = new();
    private readonly MeterListener _fetchMeter = new();

    private SurgewaveRuntime? _leader;
    private SurgewaveRuntime? _follower;
    private bool _leaderDisposed;

    public ReplicationFailoverConsistencyTests(ITestOutputHelper output)
    {
        _output = output;
        _loggerFactory = LoggerFactory.Create(builder =>
        {
            builder.AddProvider(new XunitLoggerProvider(output));
            builder.SetMinimumLevel(LogLevel.Information);
        });

        // The replication fetcher publishes how many offsets each fetch ingested; this listens to
        // that instrument the way a monitoring system would. Nothing here reads a log line.
        _fetchMeter.InstrumentPublished = (instrument, listener) =>
        {
            if (instrument.Meter.Name == BrokerMetrics.MeterName &&
                instrument.Name == "surgewave_replication_fetch_offsets")
            {
                listener.EnableMeasurementEvents(instrument);
            }
        };
        _fetchMeter.SetMeasurementEventCallback<long>((_, offsets, tags, _) =>
        {
            string? topic = null;
            var partition = -1;
            foreach (var tag in tags)
            {
                if (tag.Key == "topic") topic = tag.Value as string;
                else if (tag.Key == "partition" && tag.Value is int index) partition = index;
            }

            if (topic is not null && _fetchWatches.TryGetValue((topic, partition), out var watch))
                watch.Record(offsets);
        });
        _fetchMeter.Start();
    }

    public async ValueTask InitializeAsync()
    {
        // Both addresses are known before either broker starts, so each is told about the other from the start and
        // nothing is written into a broker's cluster state afterwards (#254). Started together and handed back
        // ready (#264): the follower is registered with the controller, and nothing is polled for (#259).
        var ports = TestPorts.Reserve(4);
        var quorum = $"1@127.0.0.1:{ports[2]}";
        var brokers = await SurgewaveRuntime.StartClusterAsync(
        [
            BrokerOptions(brokerId: 1, ports[0], ports[2], quorum, $"2:127.0.0.1:{ports[1]}:{ports[3]}"),
            BrokerOptions(brokerId: 2, ports[1], ports[3], quorum, $"1:127.0.0.1:{ports[0]}:{ports[2]}"),
        ]);
        _leader = brokers[0];
        _follower = brokers[1];
    }

    public async ValueTask DisposeAsync()
    {
        if (_leader is not null && !_leaderDisposed)
        {
            try { await _leader.DisposeAsync(); } catch (Exception ex) { _output.WriteLine($"leader dispose: {ex.Message}"); }
        }

        if (_follower is not null)
        {
            try { await _follower.DisposeAsync(); } catch (Exception ex) { _output.WriteLine($"follower dispose: {ex.Message}"); }
        }

        _loggerFactory.Dispose();
        _fetchMeter.Dispose();
    }

    [Fact(Timeout = 180_000)]
    public async Task FollowerPromotedAfterMultiBatchCatchUp_ServesCrcValidContiguousRecords()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        var leader = _leader!;
        var follower = _follower!;
        var topic = $"issue97-{Guid.NewGuid():N}";
        var tp = new SwTopicPartition { Topic = topic, Partition = 0 };

        // ── Let the follower fall behind on its own ───────────────────────────────────────────
        // The backlog this test needs comes from acks=leader, not from breaking anything. Under
        // the librdkafka default of acks=all every produce waits for the follower to acknowledge,
        // so the follower keeps exact pace and no fetch can ever carry more than one batch — the
        // concatenated path from #92 would be unreachable. Acknowledging at the leader lets the
        // producer run ahead of the 500 ms fetch cycle, and the follower picks the backlog up in
        // whole mouthfuls.
        //
        // This replaces a stall that pointed the follower's view of the leader's replication port
        // at a dead port. Nothing kept that write in place: a broker registration replayed through
        // the metadata log puts the real port back (ApplyBrokerRegistered), so whether the stall
        // held was a race the test lost on a loaded machine (#179).
        //
        // Nothing is engineered here, so nothing is assumed either: the test waits for the
        // fetcher to REPORT a fetch that carried several batches, and fails if none comes. The
        // watch is in place before the topic exists, so no fetch of it goes unseen.
        var fetches = WatchReplicationFetches(topic, partition: 0, expectedOffsets: MessageCount);

        await CreateReplicatedTopicAsync(leader, topic);
        await ProduceAsync(leader, topic, MessageCount, cancellationToken);

        Assert.Equal(MessageCount, leader.LogManager.GetLog(tp)!.NextOffset);
        _output.WriteLine($"leader holds {MessageCount} records; waiting for the follower to catch up");

        // Both waits are on what the fetcher publishes after it has appended a fetch to the
        // follower's log. The first answers as soon as it is decided: true at the first fetch that
        // ingested two or more offsets, false once the follower reached the leader's log end
        // without one — no later fetch can carry anything, so waiting on would only time out.
        var multiBatchFetch = await AwaitSignalAsync(fetches.MultiBatchFetch, fetches,
            () => "the follower neither caught up nor reported a multi-batch fetch", cancellationToken);
        Assert.True(multiBatchFetch,
            "no replication fetch carried more than one batch — the concatenated-section path from " +
            $"#92 was never exercised, so this test would prove nothing; fetches seen: {fetches.Describe()}");

        await AwaitSignalAsync(fetches.CaughtUp, fetches,
            () => $"follower never caught up (LEO {follower.LogManager.GetLog(tp)?.NextOffset} of {MessageCount})",
            cancellationToken);

        _output.WriteLine($"replication fetches: {fetches.Describe()}");
        Assert.Equal(MessageCount, follower.LogManager.GetLog(tp)!.NextOffset);

        // Oracle 2: the follower stored N separate, individually CRC-valid batches at the leader's
        // own offsets. This is the assertion #92 would fail: a whole-blob append writes one CRC
        // over the concatenation into batch 1's header, and #93 would show up as a short log.
        // Read from the log itself: consumers are given only what the leader has said to be replicated, which it says with
        // its next answer.
        var stored = await follower.LogManager.GetLog(tp)!.ReadBatchesAsync(0, maxBytes: 8 * 1024 * 1024, cancellationToken);
        Assert.Equal(MessageCount, stored.Count);
        for (var i = 0; i < stored.Count; i++)
        {
            Assert.True(RecordBatchValidator.ValidateCrc(stored[i]),
                $"batch {i} on the follower has a CRC that does not match its own bytes (#92)");
            Assert.Equal(i, RecordBatchValidator.GetBaseOffset(stored[i]));
        }

        // Oracle 3: the fetch that carried several offsets carried several BATCHES. The fetcher
        // reports offsets, not batches; the two only coincide because every batch holds exactly one
        // record, and the loop above has just proved that — 200 batches at base offsets 0..199.
        var largestFetch = fetches.LargestSpan;
        _output.WriteLine($"largest replication fetch carried {largestFetch} batches");
        Assert.True(largestFetch >= 2,
            $"the multi-batch signal fired, but the largest fetch carried {largestFetch} batch(es)");

        // ── Fail the leader over ──────────────────────────────────────────────────────────────
        // The follower has to be in the ISR first: graceful shutdown hands leadership to an ISR
        // member and silently skips the partition otherwise.
        Assert.True(
            await leader.WaitForAsync(
                () => leader.ClusterState!.GetIsrSnapshot(tp).Contains(2),
                TimeSpan.FromSeconds(60), cancellationToken),
            "the follower never joined the ISR, so leadership could not transfer");

        // Explicitly, not via DisposeAsync: that path halves the configured timeout with integer
        // division and can end up with a zero-second budget for the transfer.
        var transferred = await leader.GracefulShutdownAsync(TimeSpan.FromSeconds(20), cancellationToken);
        _output.WriteLine($"graceful shutdown transferred leadership: {transferred}");

        await leader.DisposeAsync();
        _leaderDisposed = true;

        Assert.True(
            await follower.WaitForAsync(
                () => follower.ClusterState!.GetPartitionState(tp)?.LeaderBrokerId == 2,
                TimeSpan.FromSeconds(60), cancellationToken),
            "the surviving broker never took leadership of the partition");

        Assert.Equal(MessageCount, follower.LogManager.GetLog(tp)!.NextOffset);

        // ── A client asks the promoted broker for metadata ────────────────────────────────────
        // This step is not decoration. A broker that only ever hosted a replica has the partition
        // log but no topic METADATA — replication creates the log directly and registers nothing —
        // so with auto-create enabled this request creates the topic on the spot. Creating a topic
        // used to overwrite the partition log entry with a fresh empty one, and the promoted
        // broker's records became unreachable: the consumer below read zero of 200 records, and
        // nothing anywhere reported an error (#97).
        using (var admin = new AdminClientBuilder(
            new AdminClientConfig { BootstrapServers = follower.BootstrapServers }).Build())
        {
            var metadata = admin.GetMetadata(topic, TimeSpan.FromSeconds(30));
            var partition = metadata.Topics.SelectMany(t => t.Partitions).FirstOrDefault();
            _output.WriteLine($"metadata from the new leader: partition leader={partition?.Leader}");
        }

        Assert.Equal(MessageCount, follower.LogManager.GetLog(tp)!.NextOffset);

        // ── Read it back through a CRC-checking client ────────────────────────────────────────
        var (consumed, errors) = ConsumeFromNewLeader(follower, topic, cancellationToken);
        foreach (var error in errors.Take(5))
            _output.WriteLine($"consumer error (informational): {error.Code} {error.Reason}");

        // A CRC mismatch is a client-local error; a broker-reported corrupt record is InvalidMsg.
        // Everything else — transport failures against the broker we just killed, which stays in
        // metadata because only the Raft path removes brokers — is noise and must not fail the test.
        Assert.DoesNotContain(errors, e => e.Code is ErrorCode.Local_BadMsg or ErrorCode.InvalidMsg);

        // Contiguous: no gaps, no duplicates (#93), in order.
        Assert.Equal(
            Enumerable.Range(0, MessageCount).Select(i => (long)i).ToList(),
            consumed.Select(r => r.Offset.Value).ToList());

        // And the payloads are the ones that were produced — offsets alone would not catch a batch
        // served twice with renumbered offsets.
        Assert.Equal(
            Enumerable.Range(0, MessageCount).ToList(),
            consumed.Select(r => BitConverter.ToInt32(r.Message.Value)).ToList());
    }

    [Fact(Timeout = 180_000)]
    public async Task PromotedBroker_AdvertisesTheTopicsRealShape_NotBrokerDefaults()
    {
        // #118. A broker that only ever hosted replicas has the partition logs but no topic
        // metadata of its own — replication creates the logs directly and registers nothing. Once
        // it is promoted, a client metadata request used to take the auto-create branch and invent
        // the topic from broker defaults: a three-partition topic came back as one.
        var cancellationToken = TestContext.Current.CancellationToken;
        var leader = _leader!;
        var follower = _follower!;
        var topic = $"issue118-{Guid.NewGuid():N}";
        const int PartitionCount = 3;

        using (var admin = new AdminClientBuilder(
            new AdminClientConfig { BootstrapServers = leader.BootstrapServers }).Build())
        {
            await admin.CreateTopicsAsync([
                new TopicSpecification { Name = topic, NumPartitions = PartitionCount, ReplicationFactor = 2 }
            ]);
        }

        // The follower has to have been told about the partitions before it can report them.
        Assert.True(
            await follower.WaitForAsync(
                () => Enumerable.Range(0, PartitionCount).All(p =>
                    follower.ClusterState!.GetPartitionState(new SwTopicPartition { Topic = topic, Partition = p }) is not null),
                TimeSpan.FromSeconds(60), cancellationToken),
            "the follower never learned all partitions of the topic");

        var tp = new SwTopicPartition { Topic = topic, Partition = 0 };
        // Leadership only transfers to an ISR member: without this wait GracefulShutdownAsync finds
        // no eligible leader, logs it and moves on, and the partition is left leaderless. It passes
        // in isolation because the ISR forms quickly — under a loaded suite it does not.
        Assert.True(
            await leader.WaitForAsync(
                () => leader.ClusterState!.GetIsrSnapshot(tp).Contains(2),
                TimeSpan.FromSeconds(60), cancellationToken),
            "the follower never joined the ISR, so leadership could not transfer");

        await leader.GracefulShutdownAsync(TimeSpan.FromSeconds(20), cancellationToken);
        await leader.DisposeAsync();
        _leaderDisposed = true;

        Assert.True(
            await follower.WaitForAsync(
                () => follower.ClusterState!.GetPartitionState(new SwTopicPartition { Topic = topic, Partition = 0 })?.LeaderBrokerId == 2,
                TimeSpan.FromSeconds(60), cancellationToken),
            "the surviving broker never took leadership");

        using var promotedAdmin = new AdminClientBuilder(
            new AdminClientConfig { BootstrapServers = follower.BootstrapServers }).Build();
        var metadata = promotedAdmin.GetMetadata(topic, TimeSpan.FromSeconds(30));

        var advertised = Assert.Single(metadata.Topics);
        _output.WriteLine($"promoted broker advertises {advertised.Partitions.Count} partition(s) for {topic}");

        // Before the fix this was 1 — Surgewave:DefaultNumPartitions — for a topic created with 3.
        Assert.Equal(PartitionCount, advertised.Partitions.Count);
        Assert.Equal(
            Enumerable.Range(0, PartitionCount).ToList(),
            advertised.Partitions.Select(p => p.PartitionId).OrderBy(id => id).ToList());
    }

    [Fact(Timeout = 180_000)]
    public async Task PromotedBroker_KeepsTheTopicId_SoAssignmentsCanStillBeResolved()
    {
        // The half of #118 that was left open: a broker learns a topic's identity from nowhere —
        // replication creates the partition log directly — so the promoted broker used to answer
        // metadata with an id it had invented (or none at all), and a consumer that maps an
        // assignment back by topic id could not.
        var cancellationToken = TestContext.Current.CancellationToken;
        var leader = _leader!;
        var follower = _follower!;
        var topic = $"issue118id-{Guid.NewGuid():N}";

        using (var admin = new AdminClientBuilder(
            new AdminClientConfig { BootstrapServers = leader.BootstrapServers }).Build())
        {
            await admin.CreateTopicsAsync([
                new TopicSpecification { Name = topic, NumPartitions = 1, ReplicationFactor = 2 }
            ]);
        }

        var tp = new SwTopicPartition { Topic = topic, Partition = 0 };

        Assert.True(
            await follower.WaitForAsync(
                () => follower.ClusterState!.GetPartitionState(tp) is not null,
                TimeSpan.FromSeconds(60), cancellationToken),
            "the follower never learned the partition");

        var originalId = leader.ClusterState!.GetTopic(topic)?.TopicId ?? Guid.Empty;
        Assert.NotEqual(Guid.Empty, originalId);

        // The id has to reach the follower over whichever inter-broker wire this cluster settled on.
        Assert.True(
            await follower.WaitForAsync(
                () => follower.LogManager.GetTopicMetadata(topic)?.TopicId == originalId,
                TimeSpan.FromSeconds(60), cancellationToken),
            $"the follower never learned the topic id (got {follower.LogManager.GetTopicMetadata(topic)?.TopicId}, expected {originalId})");

        // Leadership only transfers to an ISR member: without this wait GracefulShutdownAsync finds
        // no eligible leader, logs it and moves on, and the partition is left leaderless. It passes
        // in isolation because the ISR forms quickly — under a loaded suite it does not.
        Assert.True(
            await leader.WaitForAsync(
                () => leader.ClusterState!.GetIsrSnapshot(tp).Contains(2),
                TimeSpan.FromSeconds(60), cancellationToken),
            "the follower never joined the ISR, so leadership could not transfer");

        await leader.GracefulShutdownAsync(TimeSpan.FromSeconds(20), cancellationToken);
        await leader.DisposeAsync();
        _leaderDisposed = true;

        Assert.True(
            await follower.WaitForAsync(
                () => follower.ClusterState!.GetPartitionState(tp)?.LeaderBrokerId == 2,
                TimeSpan.FromSeconds(60), cancellationToken),
            "the surviving broker never took leadership");

        // Same id after promotion, and resolvable by id — that is what a next-gen consumer needs to
        // map its assignment back to a topic name.
        Assert.Equal(originalId, follower.LogManager.GetTopicMetadata(topic)?.TopicId);
        Assert.Equal(topic, follower.LogManager.GetTopicMetadataById(originalId)?.Name);
    }

    [Fact(Timeout = 180_000)]
    public async Task ClusteredCreateTopics_RefusesMoreReplicasThanTheClusterHasBrokers()
    {
        // Two brokers, three replicas asked for: the topic was created with two and the client was told nothing
        // (#315). Kafka answers INVALID_REPLICATION_FACTOR.
        var topic = $"issue315-{Guid.NewGuid():N}";
        using var admin = new AdminClientBuilder(
            new AdminClientConfig { BootstrapServers = _leader!.BootstrapServers }).Build();

        var refused = await Assert.ThrowsAsync<CreateTopicsException>(() => admin.CreateTopicsAsync(
            [new TopicSpecification { Name = topic, NumPartitions = 1, ReplicationFactor = 3 }])
            .WaitAsync(TestContext.Current.CancellationToken));

        Assert.Equal(Confluent.Kafka.ErrorCode.InvalidReplicationFactor, refused.Results.Single().Error.Code);
        Assert.Null(_leader.ClusterState!.GetTopic(topic));
        Assert.Null(_follower!.ClusterState!.GetTopic(topic));
    }

    [Fact(Timeout = 180_000)]
    public async Task ANativeElection_AskedOfTheBrokerThatIsNotTheController_IsHeldByTheController()
    {
        // The native ElectLeader answered success and asked nobody (#297).
        var cancellationToken = TestContext.Current.CancellationToken;
        var topic = $"issue297-{Guid.NewGuid():N}";
        var tp = new SwTopicPartition { Topic = topic, Partition = 0 };
        using var admin = new AdminClientBuilder(
            new AdminClientConfig { BootstrapServers = _follower!.BootstrapServers }).Build();
        // The broker asked for the election is neither the controller nor, until it is held, the leader.
        await admin.CreateTopicsAsync([new TopicSpecification { Name = topic, NumPartitions = 1, ReplicasAssignments = new() { [0] = [2, 1] } }])
            .WaitAsync(cancellationToken);
        Assert.True(await _leader!.WaitForAsync(
            () => _leader!.ClusterState!.GetIsrSnapshot(tp).Count == 2, SignalDeadline, cancellationToken), "broker 1 never came into sync");

        // The leadership moves to the replica that is not the preferred one, as a failover leaves it.
        var epoch = _leader!.ClusterState!.GetPartitionState(tp)!.LeaderEpoch;
        var moved = System.Text.Json.JsonSerializer.SerializeToUtf8Bytes(
            new LeaderChangedCommand(topic, 0, 1, epoch + 1), System.Text.Json.JsonSerializerOptions.Web);
        var index = await _leader.RaftNode!.ProposeAsync(MetadataCommandType.LeaderChanged, moved, cancellationToken);
        Assert.True(await _leader.RaftNode.WaitForCommitOfAsync(index, moved, SignalDeadline, cancellationToken));

        Assert.Equal(1, _leader.ClusterState.GetPartitionState(tp)!.LeaderBrokerId);

        await using var client = new SurgewaveNativeClient(_follower.Host, _follower.Port);
        await client.ConnectAsync(cancellationToken);

        var elected = Assert.Single(await client.Admin.ElectLeaderAsync([(topic, 0)], cancellationToken: cancellationToken));
        Assert.Equal((SurgewaveErrorCode.None, null), (elected.ErrorCode, elected.ErrorMessage));
        Assert.Equal(2, _leader.ClusterState.GetPartitionState(tp)!.LeaderBrokerId);

        var again = Assert.Single(await client.Admin.ElectLeaderAsync([(topic, 0)], cancellationToken: cancellationToken));
        Assert.Equal(SurgewaveErrorCode.ElectionNotNeeded, again.ErrorCode);
        var unknown = Assert.Single(await client.Admin.ElectLeaderAsync([(topic, 7)], cancellationToken: cancellationToken));
        Assert.Equal(SurgewaveErrorCode.PartitionNotFound, unknown.ErrorCode);
    }

    [Fact(Timeout = 180_000)]
    public async Task ClusteredCreatePartitions_AreKnownToEveryBrokerAndCanBeProducedTo()
    {
        // CreatePartitions added the partitions to the log manager of the broker asked and to nothing else (#321):
        // the other broker never learned of them, and they had no replicas and no leader.
        var cancellationToken = TestContext.Current.CancellationToken;
        var topic = $"issue321-{Guid.NewGuid():N}";
        using var admin = new AdminClientBuilder(
            new AdminClientConfig { BootstrapServers = _follower!.BootstrapServers }).Build();
        await admin.CreateTopicsAsync([new TopicSpecification { Name = topic, NumPartitions = 1, ReplicationFactor = 2 }])
            .WaitAsync(cancellationToken);
        Assert.True(await _follower.WaitForAsync(
            () => _follower.ClusterState!.GetTopic(topic) is not null, SignalDeadline, cancellationToken), "broker 2 never learned of the topic");

        // Asked of the broker that is not the controller: it hands the request on, and answers once it knows the
        // partitions itself. On the line after the answer both brokers do.
        await using var client = new SurgewaveNativeClient(_follower.Host, _follower.Port);
        await client.ConnectAsync(cancellationToken);
        await client.Topics.CreatePartitionsAsync(topic, 3, cancellationToken);
        AssertPartitions(_leader!, topic, 3);
        AssertPartitions(_follower, topic, 3);

        // Asked of the controller, which is where a Kafka admin client sends it whatever its bootstrap server is. The
        // controller answers with the entry committed; the other broker applies the metadata log on its own time, as
        // in Kafka. The test took this for the case above, and failed when that broker was slower than the answer
        // (#346, #353).
        await admin.CreatePartitionsAsync([new PartitionsSpecification { Topic = topic, IncreaseTo = 4 }])
            .WaitAsync(cancellationToken);
        AssertPartitions(_leader!, topic, 4);
        Assert.True(await _follower.WaitForAsync(
            () => _follower.ClusterState!.GetTopic(topic)!.PartitionCount == 4, SignalDeadline, cancellationToken),
            "broker 2 never learned of the fourth partition");
        AssertPartitions(_follower, topic, 4);

        using var producer = new ProducerBuilder<Null, string>(
            new ProducerConfig { BootstrapServers = _leader!.BootstrapServers, Acks = Acks.All }).Build();
        var delivered = await producer.ProduceAsync(
            new Confluent.Kafka.TopicPartition(topic, new Partition(3)), new Message<Null, string> { Value = "to the new partition" }, cancellationToken);
        Assert.Equal(PersistenceStatus.Persisted, delivered.Status);

        // Not an increase, and asked again: refused as Kafka refuses it.
        var refused = await Assert.ThrowsAsync<CreatePartitionsException>(() => admin.CreatePartitionsAsync(
            [new PartitionsSpecification { Topic = topic, IncreaseTo = 4 }]).WaitAsync(cancellationToken));
        Assert.Equal(Confluent.Kafka.ErrorCode.InvalidPartitions, refused.Results.Single().Error.Code);
    }

    // The broker knows the topic's partitions, each with both replicas and a leader.
    private static void AssertPartitions(SurgewaveRuntime broker, string topic, int count)
    {
        var known = broker.ClusterState!.GetTopic(topic)!.PartitionCount;
        Assert.True(known == count, $"broker {broker.BrokerId} knows {known} partitions, not {count}");
        for (var p = 0; p < count; p++)
        {
            var state = broker.ClusterState.GetPartitionState(new SwTopicPartition { Topic = topic, Partition = p });
            Assert.NotNull(state);
            Assert.Equal(2, state.Replicas.Count);
            Assert.True(state.LeaderBrokerId > 0, $"partition {p} has no leader on broker {broker.BrokerId}");
        }
    }

    [Fact(Timeout = 180_000)]
    public async Task ClusteredCreateTopics_KeepsTheClientsConfiguration()
    {
        // Not a transport gap at all: in cluster mode the config never reached the controller,
        // because IClusterTopicCreator.CreateTopicAsync had no parameter for it. The client was told
        // the settings had been applied — the response echoes them back — while they were dropped
        // between the handler and the controller (#118 follow-up).
        var cancellationToken = TestContext.Current.CancellationToken;
        var leader = _leader!;
        var topic = $"issue118cfg-{Guid.NewGuid():N}";

        using var admin = new AdminClientBuilder(
            new AdminClientConfig { BootstrapServers = leader.BootstrapServers }).Build();

        await admin.CreateTopicsAsync([
            new TopicSpecification
            {
                Name = topic,
                NumPartitions = 1,
                ReplicationFactor = 2,
                Configs = new Dictionary<string, string>
                {
                    ["cleanup.policy"] = "compact",
                    ["segment.bytes"] = "1048576"
                }
            }
        ]);

        Assert.True(
            await leader.WaitForAsync(
                () => leader.ClusterState!.GetTopic(topic) is not null,
                TimeSpan.FromSeconds(60), cancellationToken),
            "the controller never registered the topic");

        var stored = leader.ClusterState!.GetTopic(topic)!;
        _output.WriteLine($"controller stored config: [{string.Join(", ", stored.Config.Select(kv => $"{kv.Key}={kv.Value}"))}]");

        Assert.Equal("compact", stored.Config["cleanup.policy"]);
        Assert.Equal("1048576", stored.Config["segment.bytes"]);
    }

    /// <summary>
    /// Broker 1 is the whole controller quorum; anything joining it is an observer (#172).
    /// </summary>
    /// <remarks>
    /// One voter and one observer: a supported KRaft topology, and the partition replication these tests are
    /// about does not depend on who votes.
    /// </remarks>
    private SurgewaveRuntimeOptions BrokerOptions(
        int brokerId, int clientPort, int replicationPort, string quorum, params string[] clusterNodes)
    {
        var builder = SurgewaveRuntime.CreateBuilder()
            .WithBrokerId(brokerId)
            .WithPort(clientPort)
            .WithReplicationPort(replicationPort)
            .WithCluster(clusterNodes)
            .WithControllerQuorum(quorum);

        // Whoever is not the quorum is an observer.
        if (brokerId != 1)
            builder = builder.WithProcessRoles("broker");

        return builder
            .WithPartitions(1)
            .WithReplicationFactor(2)
            .WithAutoCreateTopics()
            .WithStorageEngine(StorageEngines.Memory)
            .WithLogging(_loggerFactory)
            // Not 3: DisposeAsync halves this with integer division, and the explicit
            // GracefulShutdownAsync above needs a budget that survives a loaded runner.
            .WithShutdownTimeout(20)
            .WithHeartbeatInterval(HeartbeatIntervalMs)
            .WithHeartbeatTimeout(HeartbeatTimeoutMs)
            .Build();
    }

    private static async Task CreateReplicatedTopicAsync(SurgewaveRuntime controller, string topic)
    {
        using var admin = new AdminClientBuilder(
            new AdminClientConfig { BootstrapServers = controller.BootstrapServers }).Build();

        await admin.CreateTopicsAsync([
            new TopicSpecification { Name = topic, NumPartitions = 1, ReplicationFactor = 2 }
        ]);
    }

    /// <summary>
    /// Produces one message per awaited call, which is one record batch per message on the broker —
    /// the batch count the follower later has to split apart. Pinned to the leader: nothing in the
    /// broker rejects a produce aimed at a follower, and a misrouted one would self-assign offsets
    /// into the replica log.
    /// </summary>
    private async Task ProduceAsync(SurgewaveRuntime leader, string topic, int count, CancellationToken cancellationToken)
    {
        using var producer = new ProducerBuilder<Null, byte[]>(new ProducerConfig
        {
            BootstrapServers = leader.BootstrapServers,
            LingerMs = 0,
            BatchNumMessages = 1,
            EnableIdempotence = false,
            MessageTimeoutMs = 30_000,
            // Deliberate, and the reason this test can see a multi-batch fetch at all: with
            // librdkafka's default acks=all every produce waits for the follower, which then never
            // falls behind by more than one batch (#179).
            Acks = Acks.Leader
        }).Build();

        for (var i = 0; i < count; i++)
        {
            await producer.ProduceAsync(
                new TopicPartition(topic, new Partition(0)),
                new Message<Null, byte[]> { Value = BitConverter.GetBytes(i) },
                cancellationToken);
        }

        producer.Flush(TimeSpan.FromSeconds(30));
        _output.WriteLine($"produced {count} messages to the leader");
    }

    private (List<ConsumeResult<Ignore, byte[]>> Consumed, List<Error> Errors) ConsumeFromNewLeader(
        SurgewaveRuntime newLeader, string topic, CancellationToken cancellationToken)
    {
        var errors = new ConcurrentQueue<Error>();

        using var consumer = new ConsumerBuilder<Ignore, byte[]>(new ConsumerConfig
        {
            BootstrapServers = newLeader.BootstrapServers,
            GroupId = $"issue97-{Guid.NewGuid():N}",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,
            // Explicit on purpose: librdkafka defaults this to false, so leaving it out would make
            // the whole test vacuous — a batch with a mismatched CRC would be consumed silently.
            CheckCrcs = true
        })
        .SetErrorHandler((_, e) => errors.Enqueue(e))
        .Build();

        // Assign rather than Subscribe: no group coordination, no rebalance, and the read starts at
        // offset 0 regardless of committed state.
        consumer.Assign(new TopicPartitionOffset(topic, new Partition(0), new Offset(0)));

        var consumed = new List<ConsumeResult<Ignore, byte[]>>();
        var deadline = DateTime.UtcNow.AddSeconds(60);

        // The token is the loop's second exit: a cancelled test leaves this poll within one 500 ms
        // Consume rather than sitting out the remaining read budget.
        while (consumed.Count < MessageCount && DateTime.UtcNow < deadline && !cancellationToken.IsCancellationRequested)
        {
            try
            {
                var result = consumer.Consume(TimeSpan.FromMilliseconds(500));
                if (result is null || result.IsPartitionEOF)
                    continue;

                consumed.Add(result);
            }
            catch (ConsumeException ex)
            {
                // A CRC failure lands here. Fail immediately with the code, rather than letting the
                // loop time out and report a count mismatch that hides the real cause.
                Assert.Fail($"consume failed with {ex.Error.Code}: {ex.Error.Reason}");
            }
        }

        consumer.CloseWithinBound();
        _output.WriteLine($"consumed {consumed.Count} records from the new leader");

        return (consumed, [.. errors]);
    }

    /// <summary>
    /// Starts collecting what the fetcher reports for one partition through the
    /// <c>surgewave_replication_fetch_offsets</c> metric. Call it before the partition exists, so
    /// that no fetch of it is missed.
    /// </summary>
    /// <remarks>
    /// This used to be reconstructed from the fetcher's Debug log line, which made the verdict of
    /// a correctness test depend on a log level: raise it in production and the check goes blind,
    /// lower it and it starts reporting. Logs are for people to read. A test asks the same
    /// instrument an operator would (#177 follow-up).
    /// </remarks>
    private ReplicationFetchWatch WatchReplicationFetches(string topic, int partition, long expectedOffsets)
    {
        var watch = new ReplicationFetchWatch(expectedOffsets);
        Assert.True(_fetchWatches.TryAdd((topic, partition), watch), $"{topic}-{partition} is watched already");
        return watch;
    }

    /// <summary>
    /// Waits for <paramref name="signal"/>, and fails with <paramref name="failure"/> — built when
    /// the deadline passes, so it describes that moment — and the fetches seen so far.
    /// </summary>
    private static async Task<T> AwaitSignalAsync<T>(
        TaskCompletionSource<T> signal, ReplicationFetchWatch fetches, Func<string> failure, CancellationToken cancellationToken)
    {
        try
        {
            return await signal.Task.WaitAsync(SignalDeadline, cancellationToken);
        }
        catch (TimeoutException)
        {
            // The shape of the fetches is the first thing worth seeing: many one-offset spans mean
            // the follower kept pace with the producer and the multi-batch path was never entered.
            Assert.Fail($"{failure()}; fetches seen: {fetches.Describe()}");
            throw;
        }
    }

    /// <summary>
    /// The replication fetches of one partition as the fetcher reported them, and the two moments a
    /// test waits for: the first fetch that ingested several offsets at once, and the point where
    /// the fetches together reached the leader's log end.
    /// </summary>
    /// <remarks>
    /// The fetcher records the metric after it has appended the fetch to the local log and moved
    /// its fetch position, so a signal raised from it describes a log that already holds the data.
    /// </remarks>
    private sealed class ReplicationFetchWatch(long expectedOffsets)
    {
        private readonly ConcurrentQueue<long> _spans = new();
        private long _ingested;
        private long _largest;

        /// <summary>
        /// <see langword="true"/> at the first fetch that ingested several offsets;
        /// <see langword="false"/> when the partition caught up without one.
        /// </summary>
        public TaskCompletionSource<bool> MultiBatchFetch { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>Completes once the fetches together ingested the expected offsets, with that total.</summary>
        public TaskCompletionSource<long> CaughtUp { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public long LargestSpan => Interlocked.Read(ref _largest);

        public void Record(long offsets)
        {
            _spans.Enqueue(offsets);

            var largest = Interlocked.Read(ref _largest);
            while (offsets > largest)
            {
                var seen = Interlocked.CompareExchange(ref _largest, offsets, largest);
                if (seen == largest)
                    break;
                largest = seen;
            }

            // The fetcher keeps at most one fetch in flight per leader, so the reports of one
            // partition arrive in order: a multi-batch fetch is settled before the total it
            // completes is looked at.
            if (offsets >= 2)
                MultiBatchFetch.TrySetResult(true);

            var ingested = Interlocked.Add(ref _ingested, offsets);
            if (ingested >= expectedOffsets)
            {
                MultiBatchFetch.TrySetResult(false);
                CaughtUp.TrySetResult(ingested);
            }
        }

        public string Describe()
        {
            var spans = _spans.ToArray();
            return $"{spans.Length} fetch(es), {Interlocked.Read(ref _ingested)} of {expectedOffsets} offsets, " +
                $"spans [{string.Join(", ", spans.Take(16))}{(spans.Length > 16 ? ", ..." : "")}]";
        }
    }
}