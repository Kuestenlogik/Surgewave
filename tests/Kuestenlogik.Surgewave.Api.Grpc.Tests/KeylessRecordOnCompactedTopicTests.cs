using Google.Protobuf;
using Kuestenlogik.Surgewave.Api.Grpc.Server;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Storage.Engine.Memory;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Api.Grpc.Tests;

/// <summary>
/// ProducerService.Produce refuses a record without a key for a compacted topic (#329), as the Kafka produce path
/// does (#323). The REST form of the rpc is transcoded from it, and ProduceBatch and ProduceStream carry each of
/// their records out through it.
/// </summary>
public sealed class KeylessRecordOnCompactedTopicTests : IAsyncLifetime
{
    private const string Compacted = "latest-by-key";
    private const string Plain = "every-record";

    private readonly string _dataDir = Directory.CreateTempSubdirectory("surgewave-grpc-keyless-").FullName;
    private readonly LogManager _logManager;
    private readonly ProducerServiceImpl _producer;

    public KeylessRecordOnCompactedTopicTests()
    {
        _logManager = new LogManager(_dataDir, new MemoryLogSegmentFactory(), persistTopicsToFile: false);
        _producer = new ProducerServiceImpl(new PayloadProducer(_logManager, new PayloadProducerOptions { AutoCreateTopics = true }));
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
        var response = await ProduceAsync(Compacted, key: null);

        Assert.Equal(ErrorCode.InvalidRecord, response.Status.ErrorCode);
        Assert.Contains(CompactedTopicKeys.Refusal, response.Status.ErrorMessage, StringComparison.Ordinal);
        Assert.Equal(-1, response.Offset);
        Assert.Equal(0, NextOffset(Compacted));
    }

    [Fact]
    public async Task ARecordWithAKeyIsAppended()
    {
        var response = await ProduceAsync(Compacted, key: "a");

        Assert.Equal(ErrorCode.None, response.Status.ErrorCode);
        Assert.Equal(1, NextOffset(Compacted));
    }

    [Fact]
    public async Task ATopicThatIsNotCompactedTakesARecordWithoutAKey()
    {
        var response = await ProduceAsync(Plain, key: null);

        Assert.Equal(ErrorCode.None, response.Status.ErrorCode);
        Assert.Equal(1, NextOffset(Plain));
    }

    private Task<ProduceResponse> ProduceAsync(string topic, string? key)
    {
        var record = new Record { Value = ByteString.CopyFromUtf8("value") };
        if (key is not null)
            record.Key = ByteString.CopyFromUtf8(key);
        return _producer.Produce(new ProduceRequest { Topic = topic, Partition = 0, Record = record }, new TestServerCallContext());
    }

    private long NextOffset(string topic) =>
        _logManager.GetLog(new Core.Models.TopicPartition { Topic = topic, Partition = 0 })?.NextOffset ?? 0;
}
