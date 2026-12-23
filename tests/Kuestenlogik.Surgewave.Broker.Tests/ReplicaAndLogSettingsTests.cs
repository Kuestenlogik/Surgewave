using Kuestenlogik.Surgewave.Broker.Composition;
using Kuestenlogik.Surgewave.Clustering.Replication;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Storage.Engine.Memory;
using Kuestenlogik.Surgewave.Testing;
using Kuestenlogik.Surgewave.Transport;
using Kuestenlogik.Surgewave.Transport.Tcp;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests;

/// <summary>
/// The broker's settings for lagging replicas, segments and retention reach what they are about, and so does a change of
/// them while the broker runs. The first three were read by nothing, and a change of the retention needed a restart.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class ReplicaAndLogSettingsTests
{
    [Fact]
    public async Task ASettingAndItsChangeArrive()
    {
        var config = new BrokerConfig
        {
            DataDirectory = Path.Combine(Path.GetTempPath(), $"surgewave-settings-{Guid.NewGuid():N}"),
            ReplicaLagTimeMaxMs = 2_000,
            ReplicaLagMaxMessages = 50,
            LogSegmentBytes = 4_096,
            LogRetentionHours = 3,
            LogRetentionBytes = 9_000,
        };
        Directory.CreateDirectory(config.DataDirectory);
        try
        {
            await using var services = new ServiceCollection()
                .AddLogging()
                .AddSingleton(config)
                .AddSingleton<ILogSegmentFactory>(new MemoryLogSegmentFactory())
                .AddSingleton<IPeerTransport>(new TcpPeerTransport())
                .AddSurgewaveBroker(config)
                .BuildServiceProvider();
            var replicas = services.GetRequiredService<ReplicaManager>();
            var logs = services.GetRequiredService<LogManager>();

            Assert.Equal(TimeSpan.FromSeconds(2), replicas.ReplicaLagTimeMax());
            Assert.Equal(50, replicas.ReplicaLagMaxMessages());
            Assert.Equal(4_096, logs.SegmentBytes());
            Assert.Equal((3, 9_000), (logs.Retention().RetentionHours, logs.Retention().RetentionBytes));

            var change = new DynamicBrokerConfig(config, NullLogger<DynamicBrokerConfig>.Instance);
            Assert.All(
                [("replica.lag.time.max.ms", "3000"), ("replica.lag.max.messages", "60"), ("log.segment.bytes", "8192"), ("log.retention.hours", "4")],
                setting => Assert.Null(change.SetConfig(setting.Item1, setting.Item2)));

            Assert.Equal(TimeSpan.FromSeconds(3), replicas.ReplicaLagTimeMax());
            Assert.Equal(60, replicas.ReplicaLagMaxMessages());
            Assert.Equal(8_192, logs.SegmentBytes());
            Assert.Equal(4, logs.Retention().RetentionHours);
            Assert.NotNull(change.SetConfig("replica.lag.time.max.ms", "0"));
        }
        finally
        {
            Directory.Delete(config.DataDirectory, recursive: true);
        }
    }
}
