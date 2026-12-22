using Kuestenlogik.Surgewave.Core.Models;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Core.Tests.Models;

[Trait("Category", TestCategories.Unit)]
public sealed class TopicMetadataMirrorTests
{
    private static TopicMetadata CreateMetadata(string name = "test-topic") => new()
    {
        Name = name,
        TopicId = Guid.NewGuid(),
        PartitionCount = 3,
        ReplicationFactor = 1,
        Config = new Dictionary<string, string>(),
        CreatedAt = DateTime.UtcNow
    };

    [Fact]
    public void MirrorProperties_DefaultFalse()
    {
        // Act
        var metadata = CreateMetadata();

        // Assert
        Assert.False(metadata.IsMirror);
        Assert.False(metadata.IsReadOnly);
        Assert.Null(metadata.SourceLinkId);
    }

    /// <summary>What makes it one is in the configuration, which every broker has, and again after a restart (#7).</summary>
    [Fact]
    public void MirrorProperties_FollowFromTheConfiguration()
    {
        var metadata = CreateMetadata();

        metadata.Config[MirrorTopicConfig.Link] = "link-1";
        metadata.Config[MirrorTopicConfig.Source] = "orders";

        Assert.True(metadata.IsMirror);
        Assert.True(metadata.IsReadOnly);
        Assert.Equal("link-1", metadata.SourceLinkId);
        Assert.Equal("orders", metadata.SourceTopic);
    }
}
