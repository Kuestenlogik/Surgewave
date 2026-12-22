using Kuestenlogik.Surgewave.Clustering.Cluster;
using Kuestenlogik.Surgewave.Clustering.InterBroker;
using Kuestenlogik.Surgewave.Clustering.InterBroker.Payloads;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Storage.Engine.Memory;
using Kuestenlogik.Surgewave.Transport.Tcp;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Clustering.Tests;

/// <summary>
/// A share partition's leader hands undeliverable records to the leader of the dead letter topic's partition over the
/// inter-broker port (#193): the batch arrives as sent, and the answer says what became of it.
/// </summary>
public sealed class NativeDeadLetterTests
{
    private static readonly TopicPartition Partition = new() { Topic = "dlq.orders", Partition = 2 };

    [Theory]
    [InlineData(ClusterRpcStatus.None)]
    [InlineData(ClusterRpcStatus.NotEnoughReplicas)]
    public async Task TheBatchArrivesAsSentAndTheAnswerIsTheAppenders(ClusterRpcStatus status)
    {
        var appender = new Recording(status);

        var (opcode, answered) = await SendAsync(appender, [1, 2, 3]);

        Assert.Equal((SurgewaveOpCode.InterBrokerDeadLetters, status), (opcode, answered));
        Assert.Equal(Partition, appender.Partition);
        Assert.Equal([1, 2, 3], appender.Batch);
    }

    [Fact]
    public async Task ABrokerWithoutAnAppenderLeadsNoSuchPartition() =>
        Assert.Equal(ClusterRpcStatus.NotLeaderForPartition, (await SendAsync(null, [1])).Status);

    private static async Task<(SurgewaveOpCode Opcode, ClusterRpcStatus Status)> SendAsync(IDeadLetterAppender? appender, byte[] batch)
    {
        var state = new ClusterState();
        var config = new ClusteringConfig { BrokerId = 0, Host = "localhost", Port = 9092, RebalanceCheckIntervalSeconds = 5 };
        var logs = new LogManager(Path.Combine(Path.GetTempPath(), $"surgewave-test-{Guid.NewGuid():N}"), new MemoryLogSegmentFactory());
        var replicas = new ReplicaManager(NullLogger<ReplicaManager>.Instance, state, logs, config, new TcpPeerTransport());
        var server = new NativeInterBrokerServer(NullLogger<NativeInterBrokerServer>.Instance, new ClusterStateInterBrokerService(
            NullLogger<ClusterStateInterBrokerService>.Instance, state, replicas, logs, 0,
            new NativeInterBrokerServerTests.StubIsrApplier(), deadLetters: appender));

        var frame = await server.ProcessAsync(SurgewaveOpCode.InterBrokerDeadLetters,
            InterBrokerFrameCodec.EncodePayload(new DeadLettersPayload(Partition.Topic, Partition.Partition, batch)), CancellationToken.None);
        // Skip the [int32 size] prefix, then read [uint16 opcode] and the answer.
        var reader = new SurgewavePayloadReader(frame.AsSpan(4));
        return ((SurgewaveOpCode)reader.ReadUInt16(), InterBrokerStatusPayload.Read(ref reader).Status);
    }

    private sealed class Recording(ClusterRpcStatus status) : IDeadLetterAppender
    {
        public TopicPartition? Partition { get; private set; }
        public byte[]? Batch { get; private set; }

        public Task<ClusterRpcStatus> AppendAsync(TopicPartition partition, ReadOnlyMemory<byte> recordBatch, CancellationToken cancellationToken)
        {
            (Partition, Batch) = (partition, recordBatch.ToArray());
            return Task.FromResult(status);
        }
    }
}
