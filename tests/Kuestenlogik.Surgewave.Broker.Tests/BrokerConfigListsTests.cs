using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Configuration;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests;

/// <summary>A list that is configured is the list, not an addition to its default.</summary>
[Trait("Category", TestCategories.Unit)]
public sealed class BrokerConfigListsTests
{
    [Theory]
    [InlineData("PLAIN")]
    [InlineData("SCRAM-SHA-256")]
    [InlineData("PLAIN", "SCRAM-SHA-512")]
    public void TheMechanismsAreThoseThatAreConfigured(params string[] mechanisms)
    {
        var config = BrokerConfigLists.Read(Section("Security:SaslMechanisms", mechanisms));

        Assert.Equal(mechanisms, config.Security.SaslMechanisms);
        Assert.Empty(config.Validate());
    }

    [Fact]
    public void TheAlgorithmsOfATokenAreThoseThatAreConfigured()
        => Assert.Equal(["ES256"], BrokerConfigLists.Read(
            Section("Security:OAuth2:AllowedAlgorithms", ["ES256"])).Security.OAuth2.AllowedAlgorithms);

    [Fact]
    public void WithoutOneTheDefaultStays()
        => Assert.Equal(["PLAIN"], BrokerConfigLists.Read(Section("Security:Users", ["a:b"])).Security.SaslMechanisms);

    private static IConfigurationRoot Section(string key, string[] values) => new ConfigurationBuilder()
        .AddInMemoryCollection(values.Select((v, i) => KeyValuePair.Create($"{key}:{i}", (string?)v))).Build();
}
