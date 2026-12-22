using System.Buffers.Binary;
using Kuestenlogik.Surgewave.Broker.Abstractions.Routing;
using Kuestenlogik.Surgewave.Coordination.Transactions;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Protocol;
using Kuestenlogik.Surgewave.Protocol.Kafka;
using Kuestenlogik.Surgewave.Protocol.Kafka.Handlers;
using Kuestenlogik.Surgewave.Protocol.Kafka.Requests;
using Kuestenlogik.Surgewave.Storage.Engine.Memory;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests;

/// <summary>
/// The Kafka wire's side of what #268 found in the native protocol, asked for by #281: with topic auto-creation
/// on, a broker asked for a topic of the cluster that it hosts no replica of must not take the topic for a
/// missing one and go on to create it — the metadata log refuses that, the topic exists.
/// </summary>
/// <remarks>
/// It does not: produce and fetch never create a topic. These tests hold that, with a creator that records every
/// creation it is asked for and refuses it as the metadata log does. Metadata, the one Kafka request that
/// auto-creates, looks the topic up in the cluster's state first; NonControllerTopicCreationTests holds that.
/// </remarks>
[Trait("Category", TestCategories.Unit)]
public sealed class KafkaClusterTopicWithoutLocalReplicaTests : IDisposable
{
    private const string Topic = "led-elsewhere";

    private readonly string _dataDir = Path.Combine(Path.GetTempPath(), "surgewave-no-replica-" + Guid.NewGuid().ToString("N"));
    private readonly LogManager _logManager;
    private readonly OffsetStore _offsetStore = OffsetStore.InMemory();
    private readonly QuotaManager _quotaManager;
    private readonly RefusingCreator _creator = new();
    private readonly DataApiHandler _handler;

    public KafkaClusterTopicWithoutLocalReplicaTests()
    {
        _logManager = new LogManager(_dataDir, new MemoryLogSegmentFactory(), persistTopicsToFile: false);
        _logManager.RouteTopicCreation(_creator);
        var config = new BrokerConfig { BrokerId = 2, AutoCreateTopics = true };
        _quotaManager = new QuotaManager(config.Quotas, NullLogger<QuotaManager>.Instance);
        var transactionCoordinator = new TransactionCoordinator(
            new ProducerStateManager(), _logManager, new TransactionIndex(), _offsetStore,
            Kuestenlogik.Surgewave.Broker.Transactions.TransactionStateLog.InMemory(),
            NullLogger<TransactionCoordinator>.Instance);
        _handler = new DataApiHandler(
            config,
            _logManager,
            transactionCoordinator,
            _quotaManager,
            new RecordBatchSerializer(NullLogger<RecordBatchSerializer>.Instance),
            aclAuthorizer: null,
            deduplicationManager: null,
            delayIndex: null,
            ttlIndex: null,
            metrics: null,
            NullLogger<DataApiHandler>.Instance);
        _handler.SetPartitionLeadership(new LedByBrokerOne());
    }

    public void Dispose()
    {
        _quotaManager.Dispose();
        _logManager.Dispose();
        _offsetStore.Dispose();
        try { Directory.Delete(_dataDir, recursive: true); } catch { /* best-effort */ }
    }

    [Fact]
    public async Task ProduceIsAnsweredNotLeaderAndCreatesNothing()
    {
        var response = await _handler.HandleAsync(
            new ProduceRequest
            {
                ApiKey = ApiKey.Produce,
                ApiVersion = 9,
                CorrelationId = 1,
                ClientId = "no-replica-test",
                RequiredAcks = 1,
                TimeoutMs = 30_000,
                TopicData =
                [
                    new ProduceRequest.TopicProduceData
                    {
                        Name = Topic,
                        PartitionData = [new ProduceRequest.PartitionProduceData { Index = 0, Records = Batch() }]
                    }
                ]
            },
            Context(),
            TestContext.Current.CancellationToken);

        var partition = Assert.IsType<ProduceResponse>(response).Responses[0].PartitionResponses[0];
        Assert.Equal(ErrorCode.NotLeaderForPartition, partition.ErrorCode);
        Assert.Empty(_creator.Asked);
        Assert.Null(_logManager.GetTopicMetadata(Topic));
    }

    /// <remarks>
    /// It was answered with an empty fetch and no error, on which a consumer asks the same broker again with no end
    /// (#287).
    /// </remarks>
    [Fact]
    public async Task FetchIsAnsweredNotLeaderAndCreatesNothing()
    {
        var response = await _handler.HandleAsync(
            new FetchRequest
            {
                ApiKey = ApiKey.Fetch,
                ApiVersion = 11,
                CorrelationId = 2,
                ClientId = "no-replica-test",
                ReplicaId = -1,
                MaxWaitMs = 0,
                MinBytes = 1,
                MaxBytes = 1024 * 1024,
                Topics =
                [
                    new FetchRequest.FetchTopic
                    {
                        Topic = Topic,
                        Partitions = [new FetchRequest.FetchPartition { Partition = 0, FetchOffset = 0, MaxBytes = 1024 * 1024 }]
                    }
                ]
            },
            Context(),
            TestContext.Current.CancellationToken);

        var partition = Assert.Single(Assert.IsType<FetchResponse>(response).Responses[0].Partitions);
        Assert.Equal(ErrorCode.NotLeaderForPartition, partition.ErrorCode);
        Assert.True(partition.RecordSet.IsEmpty);
        Assert.Empty(_creator.Asked);
        Assert.Null(_logManager.GetTopicMetadata(Topic));
    }

    // #247, KIP-951 — the answer names the leader and where it is, so the client goes there without asking for the
    // metadata first; from the versions on that have the fields.
    [Theory]
    [InlineData((short)9, false)]
    [InlineData((short)10, true)]
    public async Task ARefusedProduceNamesTheLeader(short version, bool named)
    {
        var response = Assert.IsType<ProduceResponse>(await _handler.HandleAsync(
            new ProduceRequest
            {
                ApiKey = ApiKey.Produce, ApiVersion = version, CorrelationId = 1, ClientId = "no-replica-test", RequiredAcks = 1, TimeoutMs = 30_000,
                TopicData =
                [
                    new ProduceRequest.TopicProduceData
                    {
                        Name = Topic,
                        PartitionData =
                        [
                            new ProduceRequest.PartitionProduceData { Index = 0, Records = Batch() },
                            new ProduceRequest.PartitionProduceData { Index = 1, Records = Batch() },
                        ],
                    },
                ],
            },
            Context(),
            TestContext.Current.CancellationToken));

        Assert.All(response.Responses[0].PartitionResponses, partition =>
        {
            Assert.Equal(ErrorCode.NotLeaderForPartition, partition.ErrorCode);
            Assert.Equal(named ? "1 since 7" : null, partition.CurrentLeader is { } leader ? $"{leader.LeaderId} since {leader.LeaderEpoch}" : null);
        });
        AssertEndpoints(named, response.NodeEndpoints);
    }

    [Theory]
    [InlineData((short)12, false)]
    [InlineData((short)16, true)]
    public async Task ARefusedFetchNamesTheLeader(short version, bool named)
    {
        var response = await FetchAsync(version, new FetchRequest.FetchTopic
        {
            Topic = Topic,
            Partitions = [new FetchRequest.FetchPartition { Partition = 0, FetchOffset = 0, MaxBytes = 1024 }],
        });

        var partition = Assert.Single(response.Responses[0].Partitions);
        Assert.Equal(ErrorCode.NotLeaderForPartition, partition.ErrorCode);
        Assert.Equal(named ? "1 since 7" : null, partition.CurrentLeader is { } leader ? $"{leader.LeaderId} since {leader.LeaderEpoch}" : null);
        AssertEndpoints(named, response.NodeEndpoints);
    }

    // A topic that was deleted: a consumer that is told nothing goes on asking for it.
    [Fact]
    public async Task AFetchOfATopicThatIsNotThereIsAnsweredSo()
    {
        _handler.SetPartitionLeadership(null);

        var byName = await FetchAsync(12, new FetchRequest.FetchTopic
        {
            Topic = "nobody-has-it",
            Partitions = [new FetchRequest.FetchPartition { Partition = 0, FetchOffset = 0, MaxBytes = 1024 }],
        });
        var byId = await FetchAsync(16, new FetchRequest.FetchTopic
        {
            TopicId = Guid.NewGuid(),
            Partitions = [new FetchRequest.FetchPartition { Partition = 0, FetchOffset = 0, MaxBytes = 1024 }],
        });

        Assert.Equal(ErrorCode.UnknownTopicOrPartition, Assert.Single(byName.Responses[0].Partitions).ErrorCode);
        Assert.Equal(ErrorCode.UnknownTopicId, Assert.Single(byId.Responses[0].Partitions).ErrorCode);
    }

    private static void AssertEndpoints(bool named, List<NodeEndpoint>? endpoints)
        => Assert.Equal(named ? [(1, "broker-1", 9192, "rack-a")] : [], (endpoints ?? []).Select(e => (e.NodeId, e.Host, e.Port, e.Rack)));

    private async Task<FetchResponse> FetchAsync(short version, FetchRequest.FetchTopic topic)
        => Assert.IsType<FetchResponse>(await _handler.HandleAsync(
            new FetchRequest
            {
                ApiKey = ApiKey.Fetch, ApiVersion = version, CorrelationId = 2, ClientId = "no-replica-test",
                ReplicaId = -1, MaxWaitMs = 0, MinBytes = 1, MaxBytes = 1024 * 1024, Topics = [topic],
            },
            Context(),
            TestContext.Current.CancellationToken));

    private static RequestContext Context() => new() { ConnectionState = new ConnectionState("no-replica-test"), ClientId = "no-replica-test" };

    private static ReadOnlyMemory<byte> Batch()
    {
        const int size = 100;
        var batch = new byte[size];
        BinaryPrimitives.WriteInt32BigEndian(batch.AsSpan(8, 4), size - 12);
        batch[16] = 2;
        BinaryPrimitives.WriteInt64BigEndian(batch.AsSpan(27, 8), 1_700_000_000_000);
        BinaryPrimitives.WriteInt64BigEndian(batch.AsSpan(35, 8), 1_700_000_000_000);
        BinaryPrimitives.WriteInt64BigEndian(batch.AsSpan(43, 8), -1);
        BinaryPrimitives.WriteInt16BigEndian(batch.AsSpan(51, 2), -1);
        BinaryPrimitives.WriteInt32BigEndian(batch.AsSpan(53, 4), -1);
        BinaryPrimitives.WriteInt32BigEndian(batch.AsSpan(57, 4), 1);
        return batch;
    }

    /// <summary>Every partition is led by broker 1, which this broker is not.</summary>
    private sealed class LedByBrokerOne : IPartitionLeadership
    {
        public bool IsNotLedHere(TopicPartition partition) => true;

        public PartitionLeader? LeaderOf(TopicPartition partition) => new PartitionLeader(1, 7);

        public BrokerEndpoint? EndpointOf(int brokerId) => brokerId == 1 ? new BrokerEndpoint("broker-1", 9192, "rack-a") : null;
    }

    /// <summary>The cluster's creator for a topic it already has: it refuses, as the metadata log does.</summary>
    private sealed class RefusingCreator : ITopicCreator
    {
        public List<string> Asked { get; } = [];

        public Task<TopicMetadata> CreateTopicAsync(
            string topicName, int partitionCount, short replicationFactor, Dictionary<string, string>? config,
            IReadOnlyList<IReadOnlyList<int>>? replicaAssignment, CancellationToken cancellationToken)
        {
            Asked.Add(topicName);
            return Task.FromException<TopicMetadata>(new TopicExistsException(topicName));
        }

        public Task AddPartitionsAsync(
            string topicName, int totalPartitions, IReadOnlyList<IReadOnlyList<int>>? replicaAssignment, CancellationToken cancellationToken)
            => throw new NotSupportedException();

        public Task ValidateNewTopicAsync(
            string topicName, short replicationFactor, IReadOnlyList<IReadOnlyList<int>>? replicaAssignment, CancellationToken cancellationToken)
            => throw new NotSupportedException();

        public Task ValidateNewPartitionsAsync(
            string topicName, int totalPartitions, IReadOnlyList<IReadOnlyList<int>>? replicaAssignment, CancellationToken cancellationToken)
            => throw new NotSupportedException();

        public Task DeleteTopicAsync(string topicName, CancellationToken cancellationToken) => throw new NotSupportedException();

        public IReadOnlyCollection<TopicMetadata> KnownTopics() => [];

        public TopicMetadata? KnownTopic(Guid topicId) => null;

        public TopicMetadata? KnownTopic(string topicName) => null;
    }
}
