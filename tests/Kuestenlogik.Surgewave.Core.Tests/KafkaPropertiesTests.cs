using Kuestenlogik.Surgewave.Core.Configuration;
using Xunit;

namespace Kuestenlogik.Surgewave.Core.Tests;

public sealed class KafkaPropertiesTests
{
    [Fact]
    public void AFileIsRead_AsJavaReadsIt()
    {
        var properties = KafkaProperties.Parse(new StringReader("""
            # a comment
            ! another one

              num.partitions = 3
            broker.rack:rack\=1
            broker.id 7
            super.users=User:a;\
                User:b
            log.dirs=C:\\data
            node.name=\u00EB\t.
            empty=
            alone
            num.partitions=4
            """));

        Assert.Equal("4", properties["num.partitions"]);
        Assert.Equal("rack=1", properties["broker.rack"]);
        Assert.Equal("7", properties["broker.id"]);
        Assert.Equal("User:a;User:b", properties["super.users"]);
        Assert.Equal(@"C:\data", properties["log.dirs"]);
        Assert.Equal("\u00EB\t.", properties["node.name"]);
        Assert.Equal("", properties["empty"]);
        Assert.Equal("", properties["alone"]);
        Assert.Equal(8, properties.Count);
    }

    [Fact]
    public void Properties_BecomeSettings_AndWhatHasNoneIsNamed()
    {
        var translation = Translate(("num.partitions", "3"), ("quota.producer.default", "1000"), ("super.users", "User:a;User:b"),
            ("log.dir", "/data"), ("zookeeper.connect", "zk:2181"), ("num.io.threads", "8"));

        Assert.Empty(translation.Errors);
        Assert.Equal(["num.io.threads", "zookeeper.connect"], translation.Unknown);
        Assert.Equal(new Dictionary<string, string>
        {
            ["DataDirectory"] = "/data",
            ["DefaultNumPartitions"] = "3",
            ["Quotas:ProducerBytesPerSecond"] = "1000",
            ["Security:SuperUsers:0"] = "User:a",
            ["Security:SuperUsers:1"] = "User:b",
        }, translation.Settings);
    }

    [Theory]
    [InlineData("log.retention.ms", "7200000", "2")]
    [InlineData("log.retention.minutes", "180", "3")]
    [InlineData("log.retention.hours", "5", "5")]
    [InlineData("log.retention.ms", "-1", "-1")]
    public void TheRetention_IsKeptInHours(string name, string value, string hours)
    {
        Assert.Equal(hours, Translate((name, value)).Settings["LogRetentionHours"]);
        Assert.Equal(value, KafkaProperties.FromSetting(name, hours));
    }

    [Fact]
    public void TheFinestRetention_Wins()
        => Assert.Equal("1", Translate(("log.retention.ms", "3600000"), ("log.retention.hours", "168"), ("log.retention.minutes", "120")).Settings["LogRetentionHours"]);

    [Fact]
    public void OneListener_IsTheBrokersOwn()
    {
        var settings = Translate(("listeners", "PLAINTEXT://:9092,CONTROLLER://:9093"), ("controller.listener.names", "CONTROLLER"),
            ("advertised.listeners", "PLAINTEXT://kafka.example.org:9092"),
            ("listener.security.protocol.map", "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT")).Settings;

        Assert.Equal(new Dictionary<string, string> { ["BindAddress"] = "0.0.0.0", ["Host"] = "kafka.example.org", ["Port"] = "9092" }, settings);
    }

    [Fact]
    public void AFurtherListener_KeepsItsNameAndWhatItsClientsAreTold()
    {
        var translation = Translate(("listeners", "INSIDE://0.0.0.0:9092,OUTSIDE://[::1]:9094"),
            ("advertised.listeners", "INSIDE://broker:9092,OUTSIDE://example.org:19094"),
            ("listener.security.protocol.map", "INSIDE:PLAINTEXT,OUTSIDE:PLAINTEXT"));

        Assert.Empty(translation.Errors);
        Assert.Equal("broker", translation.Settings["Host"]);
        Assert.Equal("OUTSIDE", translation.Settings["Listeners:0:Name"]);
        Assert.Equal("::1", translation.Settings["Listeners:0:BindAddress"]);
        Assert.Equal("9094", translation.Settings["Listeners:0:Port"]);
        Assert.Equal("example.org", translation.Settings["Listeners:0:AdvertisedHost"]);
        Assert.Equal("19094", translation.Settings["Listeners:0:AdvertisedPort"]);
    }

    [Theory]
    [InlineData("log.dirs", "/a,/b", "names 2 directories")]
    [InlineData("log.retention.ms", "60000", "whole number of hours")]
    [InlineData("log.retention.ms", "long", "numeric")]
    [InlineData("listeners", "SASL_SSL://:9092", "uses SASL_SSL")]
    [InlineData("listeners", "PLAINTEXT://kafka.example.org:9092", "name an IP address")]
    [InlineData("listeners", "9092", "not NAME://host:port")]
    [InlineData("listeners", "PLAINTEXT://:9092,PLAINTEXT://:9093", "twice")]
    public void WhatASettingCannotExpress_IsAnError(string name, string value, string error)
        => Assert.Contains(error, Assert.Single(Translate((name, value)).Errors), StringComparison.Ordinal);

    [Fact]
    public void TwoIdsThatDiffer_AreAnError()
        => Assert.Contains("'broker.id' is 1 and 'node.id' is 2", Assert.Single(Translate(("broker.id", "1"), ("node.id", "2")).Errors), StringComparison.Ordinal);

    private static KafkaPropertiesTranslation Translate(params (string Name, string Value)[] properties)
        => KafkaProperties.Translate(properties.ToDictionary(p => p.Name, p => p.Value));
}
