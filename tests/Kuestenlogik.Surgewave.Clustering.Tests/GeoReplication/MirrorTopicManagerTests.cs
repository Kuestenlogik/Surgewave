using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Clustering.GeoReplication;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Storage.Engine.Memory;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Clustering.Tests.GeoReplication;

[Trait("Category", TestCategories.Unit)]
public sealed class MirrorTopicManagerTests : IAsyncLifetime, IDisposable
{
    private readonly LogManager _logManager;
    private readonly MirrorTopicManager _manager;

    public MirrorTopicManagerTests()
    {
        _logManager = new LogManager(
            Path.Combine(Path.GetTempPath(), $"surgewave-test-mirror-{Guid.NewGuid():N}"),
            new MemoryLogSegmentFactory());
        _manager = new MirrorTopicManager(_logManager, NullLogger.Instance);
    }

    public ValueTask InitializeAsync() => ValueTask.CompletedTask;

    public ValueTask DisposeAsync()
    {
        _logManager.Dispose();
        return ValueTask.CompletedTask;
    }

    public void Dispose() => _logManager.Dispose();

    [Fact]
    public async Task CreateMirrorTopic_Success()
    {
        // Act
        var result = await _manager.CreateMirrorTopicAsync("link-1", "orders", 3);

        // Assert
        Assert.True(result);
        var metadata = _logManager.GetTopicMetadata("orders");
        Assert.NotNull(metadata);
        Assert.True(metadata.IsMirror);
        Assert.True(metadata.IsReadOnly);
        Assert.Equal("link-1", metadata.SourceLinkId);
    }

    [Fact]
    public async Task CreateMirrorTopic_AlreadyExists_ReturnsFalse()
    {
        // Arrange
        await _manager.CreateMirrorTopicAsync("link-1", "orders", 3);

        // Act
        var result = await _manager.CreateMirrorTopicAsync("link-1", "orders", 3);

        // Assert
        Assert.False(result);
    }

    [Fact]
    public async Task IsMirrorTopic_ReturnsTrueForMirror()
    {
        // Arrange
        await _manager.CreateMirrorTopicAsync("link-1", "events", 2);

        // Act & Assert
        Assert.True(_manager.IsMirrorTopic("events"));
    }

    [Fact]
    public void IsMirrorTopic_ReturnsFalseForNormal()
    {
        // Act & Assert
        Assert.False(_manager.IsMirrorTopic("non-existent-topic"));
    }

    [Fact]
    public async Task GetMirrorTopics_ReturnsAll()
    {
        // Arrange
        await _manager.CreateMirrorTopicAsync("link-1", "topic-a", 2);
        await _manager.CreateMirrorTopicAsync("link-1", "topic-b", 3);
        await _manager.CreateMirrorTopicAsync("link-2", "topic-c", 1);

        // Act
        var topics = _manager.GetMirrorTopics();

        // Assert
        Assert.Equal(3, topics.Count);
    }

    [Fact]
    public async Task GetMirrorTopicState_ReturnsState()
    {
        // Arrange
        await _manager.CreateMirrorTopicAsync("link-1", "orders", 4);

        // Act
        var state = _manager.GetMirrorTopicState("orders");

        // Assert
        Assert.NotNull(state);
        Assert.Equal("link-1", state.LinkId);
        Assert.Equal("orders", state.SourceTopic);
        Assert.Equal(4, state.PartitionCount);
    }

    [Fact]
    public void GetMirrorTopicState_NotFound_ReturnsNull()
    {
        // Act & Assert
        Assert.Null(_manager.GetMirrorTopicState("unknown-topic"));
    }

    [Fact]
    public async Task GetMirrorTopicsForLink_FiltersCorrectly()
    {
        // Arrange
        await _manager.CreateMirrorTopicAsync("link-1", "topic-a", 2);
        await _manager.CreateMirrorTopicAsync("link-1", "topic-b", 3);
        await _manager.CreateMirrorTopicAsync("link-2", "topic-c", 1);

        // Act
        var link1Topics = _manager.GetMirrorTopicsForLink("link-1");
        var link2Topics = _manager.GetMirrorTopicsForLink("link-2");

        // Assert
        Assert.Equal(2, link1Topics.Count);
        Assert.Single(link2Topics);
        Assert.All(link1Topics, t => Assert.Equal("link-1", t.LinkId));
        Assert.All(link2Topics, t => Assert.Equal("link-2", t.LinkId));
    }

    [Fact]
    public async Task FailoverMirrorTopic_SetsWritable()
    {
        // Arrange
        await _manager.CreateMirrorTopicAsync("link-1", "orders", 3);

        // Act
        var result = await _manager.FailoverMirrorTopicAsync("orders");

        // Assert
        Assert.True(result);
        Assert.False(_manager.IsMirrorTopic("orders"));

        var metadata = _logManager.GetTopicMetadata("orders");
        Assert.NotNull(metadata);
        Assert.False(metadata.IsMirror);
        Assert.False(metadata.IsReadOnly);
        Assert.Null(metadata.SourceLinkId);
    }

    [Fact]
    public async Task FailoverMirrorTopic_NotMirror_ReturnsFalse()
    {
        // Act
        var result = await _manager.FailoverMirrorTopicAsync("unknown-topic");

        // Assert
        Assert.False(result);
    }

    [Fact]
    public async Task PromoteMirrorTopic_WaitsForTheLag()
    {
        await _manager.CreateMirrorTopicAsync("link-1", "orders", 2);
        var lag = 10L;
        var changed = new Kuestenlogik.Surgewave.Core.Util.ChangeSignal();

        var promotion = _manager.PromoteMirrorTopicAsync(
            "orders", _ => Task.FromResult(Interlocked.Read(ref lag)), TimeSpan.FromMinutes(10), () => changed.Next);
        changed.Notify();
        changed.Notify();
        Assert.False(promotion.IsCompleted);
        Assert.True(_manager.IsMirrorTopic("orders"));

        Interlocked.Exchange(ref lag, 0);
        changed.Notify();

        Assert.Equal(0, await promotion.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken));
        Assert.False(_manager.IsMirrorTopic("orders"));
    }

    /// <summary>It was promoted when the time was up, and what was missing then was missing for good (#7).</summary>
    [Fact]
    public async Task PromoteMirrorTopic_WithRecordsMissing_LeavesItAMirror()
    {
        await _manager.CreateMirrorTopicAsync("link-1", "orders", 2);

        var left = await _manager.PromoteMirrorTopicAsync("orders", _ => Task.FromResult(3L), TimeSpan.FromMilliseconds(20));

        Assert.Equal(3, left);
        Assert.True(_manager.IsMirrorTopic("orders"));
    }

    [Fact]
    public async Task AMirror_TakesNoRecordsAndNoPartitionsOfAClient_UntilItIsFailedOver()
    {
        var ct = TestContext.Current.CancellationToken;
        await _manager.CreateMirrorTopicAsync("link-1", "orders", 1, topic: "west.orders", cancellationToken: ct);
        var partition = new TopicPartition { Topic = "west.orders", Partition = 0 };

        await Assert.ThrowsAsync<TopicReadOnlyException>(async () => await _logManager.AppendBatchAsync(partition, Batch(), ct));
        await Assert.ThrowsAsync<TopicReadOnlyException>(async () => await _logManager.AppendBatchAsync(partition, Batch().AsMemory(0), ct));
        await Assert.ThrowsAsync<TopicReadOnlyException>(async () => await _logManager.AppendBatchDirectAsync(partition, Batch(), ct));
        await Assert.ThrowsAsync<InvalidPartitionsException>(() => _logManager.AddPartitionsAsync("west.orders", 2, cancellationToken: ct));
        await _logManager.AddMirrorPartitionsAsync("west.orders", 2, ct);
        Assert.Equal(new MirrorTopicState("west.orders", "link-1", "orders", 2), _manager.GetMirrorTopicState("west.orders"));

        Assert.True(await _manager.FailoverMirrorTopicAsync("west.orders", ct));

        Assert.Equal(0, await _logManager.AppendBatchAsync(partition, Batch(), ct));
    }

    [Fact]
    public async Task WhatMakesATopicAMirror_IsNotAClientsToSet()
    {
        var ct = TestContext.Current.CancellationToken;
        var mirror = new Dictionary<string, string> { [MirrorTopicConfig.Link] = "link-1" };
        await _logManager.CreateTopicAsync("own", 1, cancellationToken: ct);
        await _manager.CreateMirrorTopicAsync("link-1", "orders", 1, cancellationToken: ct);

        await Assert.ThrowsAsync<ReservedTopicConfigException>(() => _logManager.CreateTopicAsync("other", 1, config: mirror, cancellationToken: ct));
        await Assert.ThrowsAsync<ReservedTopicConfigException>(() => _logManager.UpdateTopicConfigAsync("own", mirror, cancellationToken: ct));
        await Assert.ThrowsAsync<ReservedTopicConfigException>(() => _logManager.UpdateTopicConfigAsync("orders", [], [MirrorTopicConfig.Link], ct));

        // An admin tool that writes back what it was told of the topic, with one entry of its own.
        Assert.True(await _logManager.UpdateTopicConfigAsync(
            "orders", new Dictionary<string, string>(mirror) { ["retention.ms"] = "1000" }, cancellationToken: ct));
        Assert.Equal("1000", _logManager.GetTopicConfig("orders")!["retention.ms"]);
        Assert.True(_manager.IsMirrorTopic("orders"));
    }

    private static byte[] Batch() => new Kuestenlogik.Surgewave.Core.Storage.RecordBatchSerializer(
            NullLogger<Kuestenlogik.Surgewave.Core.Storage.RecordBatchSerializer>.Instance)
        .SerializeMessages([new Message { Offset = 0, Timestamp = 1, Key = default, Value = "v"u8.ToArray(), Headers = default }]);
}
