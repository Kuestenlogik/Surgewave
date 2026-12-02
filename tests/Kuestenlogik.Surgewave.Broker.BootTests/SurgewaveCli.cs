using System.Diagnostics;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.BootTests;

/// <summary>The built CLI (<c>surgewave.dll</c>) as a subprocess, as an operator runs it.</summary>
internal static class SurgewaveCli
{
    /// <summary>Runs the CLI with <paramref name="args"/> and returns its exit code and what it wrote.</summary>
    public static async Task<(int ExitCode, string Output)> RunAsync(CancellationToken ct, params string[] args)
    {
        var cli = ResolveCliDll();
        var psi = new ProcessStartInfo
        {
            FileName = "dotnet",
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
            CreateNoWindow = true,
            WorkingDirectory = Path.GetDirectoryName(cli)!,
        };
        psi.Environment["NO_COLOR"] = "1";
        psi.ArgumentList.Add(cli);
        foreach (var arg in args)
            psi.ArgumentList.Add(arg);

        using var process = Process.Start(psi) ?? throw new InvalidOperationException("The CLI did not start.");
        var output = process.StandardOutput.ReadToEndAsync(ct);
        var error = process.StandardError.ReadToEndAsync(ct);
        try
        {
            await process.WaitForExitAsync(ct);
        }
        catch (OperationCanceledException)
        {
            process.Kill(entireProcessTree: true);
            throw;
        }

        return (process.ExitCode, await output + await error);
    }

    private static string ResolveCliDll()
    {
        var artifacts = BrokerProcess.FindArtifactsRoot();
        var config = new DirectoryInfo(AppContext.BaseDirectory).Name; // Debug / Release
        var sep = Path.DirectorySeparatorChar;
        string Below(string path) => sep + Path.GetRelativePath(artifacts, path);
        var matches = Directory.GetFiles(artifacts, "surgewave.dll", SearchOption.AllDirectories)
            .Where(p => Below(p).Contains($"{sep}bin{sep}", StringComparison.OrdinalIgnoreCase))
            .Where(p => Below(p).Contains($"{sep}Kuestenlogik.Surgewave.Tool{sep}", StringComparison.OrdinalIgnoreCase))
            .Where(p => File.Exists(Path.Combine(Path.GetDirectoryName(p)!, "surgewave.runtimeconfig.json")))
            .OrderByDescending(p => p.Contains($"{sep}{config}{sep}", StringComparison.OrdinalIgnoreCase))
            .ThenBy(p => p.Length)
            .ToList();
        Assert.True(matches.Count > 0, $"surgewave.dll not found under '{artifacts}'. Was Kuestenlogik.Surgewave.Tool built?");
        return matches[0];
    }
}
