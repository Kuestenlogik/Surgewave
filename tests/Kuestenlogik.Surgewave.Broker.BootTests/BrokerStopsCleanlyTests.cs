using System.Net.Sockets;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.BootTests;

/// <summary>
/// The shipped broker, told to stop while clients are connected, stops and exits with 0 (#304, #256, #255).
/// </summary>
/// <remarks>
/// It ended with 0xE0434352, an unhandled exception, after five to ten seconds: its cleanup ran after the host and
/// its logging were disposed, a service was disposed a second time, the hand-over of its partitions ran beside the
/// host's own stop and reported one failed transfer for each partition of a broker that runs alone, and its
/// connections were waited for although nothing was under way on them. The broker is told to stop here as an
/// operator tells it — a console signal on Windows, SIGTERM elsewhere — with a shutdown timeout far longer than the time it
/// is given, so an exit within that time did not run the timeout out.
/// </remarks>
[Trait("Category", "Integration")]
[Collection("BrokerBoot")]
public sealed class BrokerStopsCleanlyTests
{
    [Fact(Timeout = 240_000)]
    public async Task ABrokerWithConnectionsOpenStopsAndExitsWithZero()
    {
        var ct = TestContext.Current.CancellationToken;
        var dataDir = Path.Combine(Path.GetTempPath(), "surgewave-boottest-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dataDir);

        try
        {
            await using var broker = await BrokerProcess.StartAsync(dataDir, ct, "--Surgewave:ShutdownTimeoutSeconds=600");

            // A native connection that has said hello and waits, and one that has sent nothing.
            using var native = new TcpClient();
            await native.ConnectAsync("127.0.0.1", broker.KafkaPort, ct);
            await native.GetStream().WriteAsync("SRWV\u0001"u8.ToArray(), ct);
            await native.GetStream().ReadExactlyAsync(new byte[1], ct);
            using var silent = new TcpClient();
            await silent.ConnectAsync("127.0.0.1", broker.KafkaPort, ct);

            var exitCode = await broker.StopAsync(ct);

            Assert.True(exitCode == 0, $"the broker exited with {exitCode} (0x{exitCode:X8})\n{broker.Dump()}");
            Assert.DoesNotContain("Unhandled exception", broker.Log, StringComparison.Ordinal);
            Assert.DoesNotContain("ObjectDisposedException", broker.Log, StringComparison.Ordinal);
            Assert.DoesNotContain("leadership transfers failed", broker.Log, StringComparison.Ordinal);

            // It gave up the controller office itself; it did not lose its quorum (#313).
            Assert.DoesNotContain("no longer reaches a majority", broker.Log, StringComparison.Ordinal);
            Assert.DoesNotContain("network isolation", broker.Log, StringComparison.Ordinal);
            Assert.Contains("Surgewave broker stopped", broker.Log, StringComparison.Ordinal);
        }
        finally
        {
            BrokerProcess.TryDelete(dataDir);
        }
    }
}
