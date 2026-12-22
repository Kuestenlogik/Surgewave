using Kuestenlogik.Surgewave.Clustering.GeoReplication;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Clustering.Tests.GeoReplication;

[Trait("Category", TestCategories.Unit)]
public sealed class ClusterLinkConfigTests
{
    [Fact]
    public void DefaultValues()
    {
        // Act
        var config = new ClusterLinkConfig
        {
            LinkId = "link-1",
            RemoteBootstrapServers = "remote:9092"
        };

        // Assert
        Assert.Equal(500, config.FetchIntervalMs);
        Assert.Equal(1024 * 1024, config.FetchMaxBytes);
        Assert.Equal(4, config.FetcherThreads);
        Assert.Equal(30_000, config.MetadataSyncIntervalMs);
        Assert.Equal(10_000, config.ConsumerOffsetSyncIntervalMs);
        Assert.Null(config.RemoteClusterId);
    }

    [Fact]
    public void TopicFilter_DefaultMatchAll()
    {
        // Act
        var config = new ClusterLinkConfig
        {
            LinkId = "link-1",
            RemoteBootstrapServers = "remote:9092"
        };

        // Assert
        Assert.Equal(".*", config.TopicFilter);
    }

    [Fact]
    public void TopicExcludes_DefaultEmpty()
    {
        // Act
        var config = new ClusterLinkConfig
        {
            LinkId = "link-1",
            RemoteBootstrapServers = "remote:9092"
        };

        // Assert
        Assert.Empty(config.TopicExcludes);
    }

    [Fact]
    public void SyncDefaults()
    {
        // Act
        var config = new ClusterLinkConfig
        {
            LinkId = "link-1",
            RemoteBootstrapServers = "remote:9092"
        };

        // Assert
        Assert.True(config.SyncConsumerOffsets);
        Assert.True(config.SyncTopicConfigs);
        Assert.False(config.SyncAcls);
    }

    [Theory]
    [InlineData("PLAINTEXT", "PLAIN", null, null, true)]
    [InlineData("SSL", "PLAIN", null, null, true)]
    [InlineData("SASL_SSL", "SCRAM-SHA-512", "link", "secret", true)]
    [InlineData("sasl_plaintext", "plain", "link", "secret", true)]
    [InlineData("SASL_SSL", "SCRAM-SHA-256", "link", null, false)]
    [InlineData("SASL_SSL", "GSSAPI", "link", "secret", false)]
    [InlineData("TLS", "PLAIN", null, null, false)]
    public void HowTheRemoteIsSpokenTo_IsChecked(string protocol, string mechanism, string? user, string? password, bool valid)
    {
        var config = new ClusterLinkConfig
        {
            LinkId = "link-1", RemoteBootstrapServers = "remote:9092",
            SecurityProtocol = protocol, SaslMechanism = mechanism, SaslUsername = user, SaslPassword = password,
        };

        Assert.Equal(valid, config.Validate().Count == 0);
    }

    [Fact]
    public void ANameNoTopicMayHave_AndAPatternThatIsNone_AreRefused()
    {
        var config = new ClusterLinkConfig
        {
            LinkId = "link-1", RemoteBootstrapServers = "remote:9092", TopicPrefix = "west/", TopicFilter = "(", ConsumerGroupFilter = "[",
        };

        Assert.Equal(3, config.Validate().Count);
    }
}
