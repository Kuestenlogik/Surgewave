using System.Net;
using System.Net.Sockets;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.BootTests;

/// <summary>
/// A broker whose client port another process has exits with an error (#263). It said so in its log and ran on, live
/// and never ready, with nothing that would have tried the port again.
/// </summary>
[Trait("Category", "Integration")]
public sealed class TakenPortTests
{
    [Fact(Timeout = 240_000)]
    public async Task ABrokerThatCannotBindItsClientPortExits()
    {
        var ct = TestContext.Current.CancellationToken;
        var dataDir = Path.Combine(Path.GetTempPath(), "surgewave-boottest-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dataDir);
        using var other = new TcpListener(IPAddress.Loopback, 0) { ExclusiveAddressUse = true };
        other.Start();
        var ports = BrokerPorts.Reserve() with { Kafka = ((IPEndPoint)other.LocalEndpoint).Port };

        try
        {
            await using var broker = BrokerProcess.Launch(dataDir, ports, "--Surgewave:Connect:Enabled=false");
            var exitCode = await broker.WaitForExitAsync(ct);

            Assert.True(exitCode == 1, $"a broker whose client port is taken exited with code {exitCode}\n{broker.Dump()}");
            Assert.Contains($"127.0.0.1:{ports.Kafka} did not start", broker.Log, StringComparison.Ordinal);
            Assert.False(broker.HasReportedReady, broker.Dump());
        }
        finally
        {
            BrokerProcess.TryDelete(dataDir);
        }
    }
}
