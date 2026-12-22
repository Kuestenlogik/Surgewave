using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.BootTests;

/// <summary>
/// A share group's configs are changed and described with the shipped broker (KIP-1240, KIP-1191, #193).
/// </summary>
/// <remarks>
/// The shipped broker never handed the share groups' config store to the handler of the config requests, so every change
/// was refused with "Share-group coordinator not available on this broker."; only tests that built the handler
/// themselves could set one.
/// </remarks>
[Trait("Category", "Integration")]
public sealed class ShareGroupConfigsTests
{
    [Fact(Timeout = 120_000)]
    public async Task AGroupsConfigIsSetAndDescribed()
    {
        var ct = TestContext.Current.CancellationToken;
        var dataDir = Path.Combine(Path.GetTempPath(), "surgewave-boottest-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dataDir);
        try
        {
            await using var broker = await BrokerProcess.StartAsync(dataDir, ct);
            using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = broker.BootstrapServers }).Build();
            var group = new ConfigResource { Type = ResourceType.Group, Name = "sg" };

            await admin.IncrementalAlterConfigsAsync(new Dictionary<ConfigResource, List<ConfigEntry>>
            {
                [group] = [new ConfigEntry { Name = "errors.deadletterqueue.topic.name", Value = "dlq.sg", IncrementalOperation = AlterConfigOpType.Set }],
            });
            var described = (await admin.DescribeConfigsAsync([group])).Single();

            Assert.Equal("dlq.sg", described.Entries["errors.deadletterqueue.topic.name"].Value);
            Assert.Equal("5", described.Entries["share.delivery.count.limit"].Value);
        }
        finally
        {
            try { Directory.Delete(dataDir, recursive: true); } catch (IOException) { /* the broker's last writes */ }
        }
    }
}
