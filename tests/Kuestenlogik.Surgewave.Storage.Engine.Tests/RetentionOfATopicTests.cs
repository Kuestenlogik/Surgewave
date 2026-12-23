using Kuestenlogik.Surgewave.Core.Configuration;
using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Storage.Engine.Memory;
using Kuestenlogik.Surgewave.Testing;
using Batches = Kuestenlogik.Surgewave.Testing.TestRecordBatch;
using Xunit;

namespace Kuestenlogik.Surgewave.Storage.Engine.Tests;

/// <summary>
/// How long the records of a topic stay. The broker's retention was applied to every log: a topic's own
/// <c>retention.ms</c> and <c>retention.bytes</c> had no effect, and a compacted topic lost its records with it.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class RetentionOfATopicTests : IDisposable
{
    private static readonly RetentionPolicy Short = new() { RetentionMs = 1 };

    private readonly string _directory = Path.Combine(Path.GetTempPath(), $"surgewave-retention-{Guid.NewGuid():N}");
    private LogManager? _logs;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public void Dispose() => _logs?.Dispose();

    [Theory]
    [InlineData("compact", null, null)]
    [InlineData("delete", "retention.ms", "-1")]
    public async Task ATopicThatKeepsItsRecords_IsNoneOfTheBrokersRetention(string cleanup, string? setting, string? value)
    {
        var log = await WrittenAsync(Short, cleanup, (setting, value));

        Assert.Equal(0, _logs!.ApplyRetentionPolicy());
        Assert.Equal(0, log.LogStartOffset);
    }

    [Fact]
    public void MinusOneIsUnlimited_AndNotTheBrokersValue()
    {
        Assert.Equal(-1, ConfigParser.GetRetentionMs(new() { ["retention.ms"] = "-1" }, 5));
        Assert.Equal(-1, ConfigParser.GetRetentionMs(new() { ["retention"] = "-1" }, 5));
        Assert.Equal(-1, ConfigParser.GetRetentionBytes(new() { ["retention.bytes"] = "-1" }, 5));
    }

    [Theory]
    [InlineData("delete")]
    [InlineData("compact,delete")]
    public async Task ATopicWithoutARetentionOfItsOwn_HasTheBrokers(string cleanup)
    {
        var log = await WrittenAsync(Short, cleanup);

        Assert.True(_logs!.ApplyRetentionPolicy() > 0);
        // The segment that is written to stays.
        Assert.Single(log.Segments);
        Assert.True(log.LogStartOffset is > 0 and < 10);
    }

    [Theory]
    [InlineData("retention.ms", "1")]
    [InlineData("retention.bytes", "300")]
    public async Task ATopicsOwnRetention_CountsWhereTheBrokerKeepsEverything(string setting, string value)
    {
        var log = await WrittenAsync(RetentionPolicy.Unlimited, "delete", (setting, value));

        Assert.True(_logs!.ApplyRetentionPolicy() > 0);
        Assert.True(log.LogStartOffset > 0);
    }

    /// <summary>With little traffic the segment is never full, and its records would stay for good.</summary>
    [Fact]
    public async Task TheLastSegmentGoesToo_OnceAllOfItHasExpired()
    {
        var log = await WrittenAsync(RetentionPolicy.Unlimited, "delete", ("retention.ms", "1"));

        _logs!.ApplyRetentionPolicy();
        _logs.ApplyRetentionPolicy();

        Assert.Equal(10, log.LogStartOffset);
        Assert.Equal(10, await _logs.AppendBatchAsync(log.TopicPartition, Batches.Create(), Ct));
        Assert.Single(await log.ReadBatchesAsync(10, 1024, Ct));
    }

    /// <summary>A segment was as old as its first record, and one that fills slowly took records of today with it.</summary>
    [Fact]
    public async Task ASegmentStaysAsLongAsItsNewestRecord()
    {
        var soon = DateTimeOffset.UtcNow.AddHours(1).ToUnixTimeMilliseconds();
        var log = await WrittenAsync(Short, "delete", timestampOf: i => i == 3 ? soon : Batches.Timestamp);

        _logs!.ApplyRetentionPolicy();

        // What follows it stays as well: a log has no holes.
        Assert.InRange(log.LogStartOffset, 1, 3);
        Assert.NotEmpty(await log.ReadBatchesAsync(3, 1024, Ct));
    }

    private async Task<PartitionLog> WrittenAsync(
        RetentionPolicy ofTheBroker, string cleanup, (string? Name, string? Value) setting = default, Func<int, long>? timestampOf = null)
    {
        // The broker's segment size: a topic that has none takes it.
        _logs = new LogManager(_directory, new MemoryLogSegmentFactory(), persistTopicsToFile: false)
        {
            Retention = () => ofTheBroker,
            SegmentBytes = () => 200,
        };
        var config = new Dictionary<string, string> { ["cleanup.policy"] = cleanup };
        if (setting is { Name: { } name, Value: { } value })
            config[name] = value;
        await _logs.CreateTopicAsync("orders", 1, config: config, cancellationToken: Ct);
        var partition = new TopicPartition { Topic = "orders", Partition = 0 };
        for (var i = 0; i < 10; i++)
            await _logs.AppendBatchAsync(partition, Batches.Create(timestamp: timestampOf?.Invoke(i) ?? Batches.Timestamp), Ct);

        await Task.Delay(20, Ct);
        var log = Assert.IsType<PartitionLog>(_logs.GetLog(partition));
        Assert.True(log.Segments.Count > 2);
        return log;
    }
}
