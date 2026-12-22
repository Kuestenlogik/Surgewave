using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.InterBroker;
using Kuestenlogik.Surgewave.Clustering.InterBroker.Payloads;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Testing;
using Kuestenlogik.Surgewave.Transport.Tcp;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Clustering.Tests;

/// <summary>
/// A broker hands what a client of a payload protocol published to the leader of its partition (#335): the leader
/// appends it and says where, and a broker that does not lead the partition appends nothing.
/// </summary>
public sealed class NativeForwardRecordsTests : IDisposable
{
    private const int Local = 0;
    private static readonly TopicPartition Partition = new() { Topic = "orders", Partition = 1 };

    private readonly ClusterState _state = new();
    private readonly Core.Storage.LogManager _logs = TestLogManager.CreateInMemory();

    public void Dispose() => _logs.Dispose();

    [Fact]
    public async Task TheLeaderAppendsTheRecordsAndSaysWhere()
    {
        var log = _logs.GetOrCreateLog(Partition);
        LedBy(Local);

        Assert.Equal(new ForwardRecordsResponsePayload(ClusterRpcStatus.None, 0), await SendAsync());
        Assert.Equal(new ForwardRecordsResponsePayload(ClusterRpcStatus.None, 2), await SendAsync());
        Assert.Equal(4, log.NextOffset);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(null)]
    public async Task ABrokerThatDoesNotLeadThePartitionAppendsNothing(int? leader)
    {
        var log = _logs.GetOrCreateLog(Partition);
        if (leader is { } other)
            LedBy(other);

        Assert.Equal(new ForwardRecordsResponsePayload(ClusterRpcStatus.NotLeaderForPartition, -1), await SendAsync());
        Assert.Equal(0, log.NextOffset);
    }

    private void LedBy(int leader) => _state.UpdatePartitionState(Partition, state => state.LeaderBrokerId = leader);

    private async Task<ForwardRecordsResponsePayload> SendAsync()
    {
        var config = new ClusteringConfig { BrokerId = Local, Host = "localhost", Port = 9092, RebalanceCheckIntervalSeconds = 5 };
        var replicas = new ReplicaManager(NullLogger<ReplicaManager>.Instance, _state, _logs, config, new TcpPeerTransport());
        var server = new NativeInterBrokerServer(NullLogger<NativeInterBrokerServer>.Instance, new ClusterStateInterBrokerService(
            NullLogger<ClusterStateInterBrokerService>.Instance, _state, replicas, _logs, Local, new NativeInterBrokerServerTests.StubIsrApplier()));

        var frame = await server.ProcessAsync(SurgewaveOpCode.InterBrokerForwardRecords,
            InterBrokerFrameCodec.EncodePayload(new ForwardRecordsPayload(Partition.Topic, Partition.Partition, TestRecordBatch.Create(2))),
            TestContext.Current.CancellationToken);
        // Skip the [int32 size] prefix, then read [uint16 opcode] and the answer.
        var reader = new SurgewavePayloadReader(frame.AsSpan(4));
        Assert.Equal(SurgewaveOpCode.InterBrokerForwardRecords, (SurgewaveOpCode)reader.ReadUInt16());
        return ForwardRecordsResponsePayload.Read(ref reader);
    }
}
