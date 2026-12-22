using System.Diagnostics;
using Kuestenlogik.Surgewave.Client.Native;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.BootTests;

/// <summary>
/// What a native client gets when the process of its broker dies or is stopped in its tracks (#301): a request that
/// waits for its answer fails with the broker it was, instead of waiting for as long as the client runs.
/// </summary>
[Trait("Category", "Integration")]
public sealed class ClientOfABrokerThatDiesTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(60);

    [Theory(Timeout = 180_000)]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ARequestThatWaitsFailsWhenTheBrokerProcessDiesOrStops(bool onlyStopped)
    {
        // A process that is stopped keeps its connections, and the operating system answers for it.
        if (onlyStopped && OperatingSystem.IsWindows())
            Assert.Skip("Windows has no signal that stops a process.");

        var ct = TestContext.Current.CancellationToken;
        var dataDir = Path.Combine(Path.GetTempPath(), "surgewave-boottest-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dataDir);
        try
        {
            await using var broker = await BrokerProcess.StartAsync(dataDir, ct);
            await using var client = new SurgewaveNativeClient("127.0.0.1", broker.KafkaPort) { ResponseTimeout = TimeSpan.FromSeconds(4) };
            await client.ConnectAsync(ct).WaitAsync(Bound, ct);
            await client.Topics.CreateAsync("waited-on", partitions: 1, cancellationToken: ct).WaitAsync(Bound, ct);

            // Longer than the response timeout: the broker answers the client's pings meanwhile.
            var empty = await client.Messaging.ReceiveAsync("waited-on", 0, 0, maxWaitMs: 7000, cancellationToken: ct).WaitAsync(Bound, ct);
            Assert.Empty(empty.Messages);

            var waiting = client.Messaging.ReceiveAsync("waited-on", 0, 0, maxWaitMs: 600_000, cancellationToken: ct);
            await client.Messaging.PingAsync(ct).WaitAsync(Bound, ct);
            if (onlyStopped)
                await SignalAsync("STOP", broker.ProcessId, ct);
            else
                await broker.KillAsync(ct);

            var failure = await Assert.ThrowsAnyAsync<IOException>(() => waiting.WaitAsync(Bound, ct));
            Assert.Contains($"127.0.0.1:{broker.KafkaPort}", failure.Message, StringComparison.Ordinal);
            Assert.Equal(onlyStopped, failure.Message.Contains("did not answer", StringComparison.Ordinal));
            Assert.False(client.IsConnected);

            if (onlyStopped)
                await SignalAsync("CONT", broker.ProcessId, ct);
        }
        finally
        {
            BrokerProcess.TryDelete(dataDir);
        }
    }

    private static async Task SignalAsync(string signal, int processId, CancellationToken ct)
    {
        using var kill = Process.Start("kill", [$"-{signal}", processId.ToString(System.Globalization.CultureInfo.InvariantCulture)]);
        await kill.WaitForExitAsync(ct);
        Assert.Equal(0, kill.ExitCode);
    }
}
