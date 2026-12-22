using Kuestenlogik.Surgewave.Client;
using Kuestenlogik.Surgewave.Client.Native;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Runtime;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests;

/// <summary>
/// A client that names a topic the cluster has and this broker is about to learn of: the auto-creation it starts is refused,
/// the topic exists. The request was answered as a failure of the broker's.
/// </summary>
public sealed class NativeAutoCreationRaceTests
{
    [Fact(Timeout = 60_000)]
    public async Task ATopicOnItsWay_TakesTheRecord()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var runtime = await SurgewaveRuntime.CreateBuilder().WithMemoryStorage().Build().StartAsync(ct);
        runtime.LogManager.RouteTopicCreation(new ExistingTopics(async topic =>
        {
            // After the refusal has been given, as the metadata log is applied on its own time.
            await Task.Delay(200, ct);
            runtime.LogManager.EnsureTopicMetadata(topic, Guid.NewGuid(), 1, 1);
        }));
        await using var client = new SurgewaveNativeClient(runtime.Host, runtime.Port);
        await client.ConnectAsync(ct);

        await client.Messaging.SendAsync("orders", 0, null, "first"u8.ToArray(), ct);

        Assert.Equal(1, runtime.LogManager.GetLog(new TopicPartition { Topic = "orders", Partition = 0 })?.NextOffset);
    }

    [Fact(Timeout = 60_000)]
    public async Task ATopicThatDoesNotCome_IsAnsweredNotLeader()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var runtime = await SurgewaveRuntime.CreateBuilder().WithMemoryStorage().Build().StartAsync(ct);
        runtime.LogManager.RouteTopicCreation(new ExistingTopics(_ => Task.CompletedTask));
        await using var client = new SurgewaveNativeClient(runtime.Host, runtime.Port);
        await client.ConnectAsync(ct);

        var refused = await Assert.ThrowsAsync<ProtocolException>(
            () => client.Messaging.SendAsync("orders", 0, null, "first"u8.ToArray(), ct));

        Assert.Contains(nameof(SurgewaveErrorCode.NotLeader), refused.Message, StringComparison.Ordinal);
    }

    /// <summary>A cluster that has every topic already, and tells of the one asked for by <paramref name="arrive"/>.</summary>
    private sealed class ExistingTopics(Func<string, Task> arrive) : ITopicCreator
    {
        public Task<TopicMetadata> CreateTopicAsync(
            string topicName, int partitionCount, short replicationFactor, Dictionary<string, string>? config,
            IReadOnlyList<IReadOnlyList<int>>? replicaAssignment, CancellationToken cancellationToken)
        {
            _ = arrive(topicName);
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

        public TopicMetadata? KnownTopic(string topicName) => null;

        public TopicMetadata? KnownTopic(Guid topicId) => null;

        public IReadOnlyCollection<TopicMetadata> KnownTopics() => [];
    }
}
