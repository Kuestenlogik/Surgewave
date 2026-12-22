using System.Diagnostics;
using System.Runtime.InteropServices;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.BootTests;

/// <summary>A process a test started ends with the test host (#359).</summary>
[Trait("Category", "Integration")]
public sealed class ProcessGuardTests
{
    [Fact]
    public async Task TheProcessEndsWhenTheHostIsGone()
    {
        using var process = Sleeping();
        using var guard = ProcessGuard.Over(process);
        Assert.False(process.HasExited);

        guard.CloseAsTheSystemDoes();

        using var bound = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        bound.CancelAfter(TimeSpan.FromSeconds(30));
        await process.WaitForExitAsync(bound.Token);
    }

    [Fact]
    public async Task AGuardOverAProcessThatHasEndedEndsQuietly()
    {
        using var process = Sleeping();
        var guard = ProcessGuard.Over(process);
        process.Kill();
        await process.WaitForExitAsync(TestContext.Current.CancellationToken);

        guard.Dispose();
    }

    // Runs for far longer than the test, by itself.
    private static Process Sleeping() => Process.Start(
        RuntimeInformation.IsOSPlatform(OSPlatform.Windows)
            ? new ProcessStartInfo("ping", "-n 600 127.0.0.1") { UseShellExecute = false, CreateNoWindow = true, RedirectStandardOutput = true }
            : new ProcessStartInfo("sleep", "600") { UseShellExecute = false })!;
}
