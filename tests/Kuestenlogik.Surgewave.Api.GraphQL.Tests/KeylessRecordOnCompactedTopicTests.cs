using HotChocolate;
using Kuestenlogik.Surgewave.Api.GraphQL.Services;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Storage.Engine.Memory;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Api.GraphQL.Tests;

/// <summary>
/// The produceMessage mutation refuses a record without a key for a compacted topic (#329), as the Kafka produce
/// path does (#323), with an error the client can read.
/// </summary>
public sealed class KeylessRecordOnCompactedTopicTests : IAsyncLifetime
{
    private const string Compacted = "latest-by-key";
    private const string Plain = "every-record";

    private readonly string _dataDir = Directory.CreateTempSubdirectory("surgewave-graphql-keyless-").FullName;
    private readonly LogManager _logManager;
    private readonly GraphQLBrokerService _service;

    public KeylessRecordOnCompactedTopicTests()
    {
        _logManager = new LogManager(_dataDir, new MemoryLogSegmentFactory(), persistTopicsToFile: false);
        _service = new GraphQLBrokerService(
            _logManager, new PayloadProducer(_logManager, new PayloadProducerOptions { AutoCreateTopics = true }),
            listGroups: null, getClusterInfo: null, NullLogger<GraphQLBrokerService>.Instance);
    }

    public async ValueTask InitializeAsync()
    {
        var ct = TestContext.Current.CancellationToken;
        await _logManager.CreateTopicAsync(
            Compacted, 1, config: new Dictionary<string, string> { ["cleanup.policy"] = "compact" }, cancellationToken: ct);
        await _logManager.CreateTopicAsync(Plain, 1, cancellationToken: ct);
    }

    public ValueTask DisposeAsync()
    {
        _logManager.Dispose();
        try { Directory.Delete(_dataDir, recursive: true); } catch (IOException) { /* best-effort */ }
        return ValueTask.CompletedTask;
    }

    [Fact]
    public async Task ARecordWithoutAKeyIsRefusedAndNotAppended()
    {
        var refused = await Assert.ThrowsAsync<GraphQLException>(() =>
            _service.ProduceMessageAsync(Compacted, key: null, "value", 0, TestContext.Current.CancellationToken));

        var error = Assert.Single(refused.Errors);
        Assert.Equal("INVALID_RECORD", error.Code);
        Assert.Contains(CompactedTopicKeys.Refusal, error.Message, StringComparison.Ordinal);
        Assert.Equal(0, NextOffset(Compacted));
    }

    [Fact]
    public async Task ARecordWithAKeyIsAppended()
    {
        await _service.ProduceMessageAsync(Compacted, "a", "value", 0, TestContext.Current.CancellationToken);

        Assert.Equal(1, NextOffset(Compacted));
    }

    [Fact]
    public async Task ATopicThatIsNotCompactedTakesARecordWithoutAKey()
    {
        await _service.ProduceMessageAsync(Plain, key: null, "value", 0, TestContext.Current.CancellationToken);

        Assert.Equal(1, NextOffset(Plain));
    }

    private long NextOffset(string topic) =>
        _logManager.GetLog(new TopicPartition { Topic = topic, Partition = 0 })?.NextOffset ?? 0;
}
