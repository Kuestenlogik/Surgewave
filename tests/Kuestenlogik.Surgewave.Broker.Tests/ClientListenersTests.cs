using Kuestenlogik.Surgewave.Broker;
using Kuestenlogik.Surgewave.Core.Configuration;
using Microsoft.Extensions.Configuration;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests;

/// <summary>
/// The further client listeners of a broker (#273): what the configuration says, what a broker advertises for it, and
/// what is refused before the broker starts.
/// </summary>
public sealed class ClientListenersTests
{
    [Theory]
    [InlineData(0, "broker-0.example.com", 31000)]
    [InlineData(2, "broker-2.example.com", 31002)]
    public void OneConfigurationAdvertisesAnAddressPerBroker(int brokerId, string host, int port)
    {
        var config = Bound(brokerId, new()
        {
            ["Listeners:0:Name"] = "EXTERNAL",
            ["Listeners:0:Port"] = "9192",
            ["Listeners:0:AdvertisedHost"] = "broker-{id}.example.com",
            ["Listeners:0:AdvertisedPort"] = "31000",
            ["Listeners:0:AdvertisedPortPlusBrokerId"] = "true",
        });

        Assert.Empty(config.Validate());
        Assert.Equal((host, port), config.EndpointFor("EXTERNAL"));
        Assert.Equal((host, port), config.EndpointFor("external"));
        Assert.Equal(("10.0.0.1", 9092), config.EndpointFor(null));

        var advertised = Assert.Single(config.AdvertisedListeners());
        Assert.Equal(("EXTERNAL", host, port), (advertised.Name, advertised.Host, advertised.Port));
        Assert.Equal("PLAINTEXT://10.0.0.1:9092,EXTERNAL://10.0.0.1:9192", config.DescribeListeners());
        Assert.Equal($"PLAINTEXT://10.0.0.1:9092,EXTERNAL://{host}:{port}", config.DescribeAdvertisedListeners());
    }

    [Fact]
    public void AnAddressPerBrokerIdGoesBeforeThePattern_AndThePortIsTheListenersOwnUnlessSaid()
    {
        var config = Bound(1, new()
        {
            ["Listeners:0:Name"] = "EXTERNAL",
            ["Listeners:0:Port"] = "9192",
            ["Listeners:0:AdvertisedHosts:0"] = "203.0.113.10",
            ["Listeners:0:AdvertisedHosts:1"] = "203.0.113.11",
        });

        Assert.Empty(config.Validate());
        Assert.Equal(("203.0.113.11", 9192), config.EndpointFor("EXTERNAL"));

        // A broker the list does not name, and no pattern for it.
        config.BrokerId = 2;
        Assert.Contains(config.Validate(), e => e.Contains("AdvertisedHost for broker 2", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData("", 9192, "external", null, "has no Name")]
    [InlineData("PLAINTEXT", 9192, "external", null, "'PLAINTEXT' is taken")]
    [InlineData("replication", 9192, "external", null, "'replication' is taken")]
    [InlineData("EXTERNAL", 0, "external", null, "Port 0 is not a port")]
    [InlineData("EXTERNAL", 9092, "external", null, "port 9092 is the one of Port")]
    [InlineData("EXTERNAL", 10092, "external", null, "port 10092 is the one of ReplicationPort")]
    [InlineData("EXTERNAL", 9192, "", null, "names no AdvertisedHost")]
    [InlineData("EXTERNAL", 9192, "external", "a-name", "'a-name' is not an IP address")]
    public void AListenerNoClientCouldUseIsRefused(string name, int port, string advertisedHost, string? bindAddress, string because)
    {
        var config = new BrokerConfig
        {
            Host = "10.0.0.1",
            Listeners = [new ClientListener { Name = name, Port = port, AdvertisedHost = advertisedHost, BindAddress = bindAddress }],
        };

        Assert.Contains(config.Validate(), e => e.Contains(because, StringComparison.Ordinal));
    }

    [Fact]
    public void TwoListenersNeedTwoNamesAndTwoPorts()
    {
        var config = new BrokerConfig
        {
            Listeners =
            [
                new ClientListener { Name = "EXTERNAL", Port = 9192, AdvertisedHost = "a" },
                new ClientListener { Name = "external", Port = 9192, AdvertisedHost = "b" },
            ],
        };

        var errors = config.Validate();
        Assert.Contains(errors, e => e.Contains("Listeners[1]: the name 'external' is taken", StringComparison.Ordinal));
        Assert.Contains(errors, e => e.Contains("Listeners[1]: port 9192 is the one of Listeners[0]", StringComparison.Ordinal));
    }

    private static BrokerConfig Bound(int brokerId, Dictionary<string, string?> values)
    {
        var config = new BrokerConfig { BrokerId = brokerId, Host = "10.0.0.1" };
        new ConfigurationBuilder().AddInMemoryCollection(values).Build().Bind(config);
        return config;
    }
}
