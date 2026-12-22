using System.Diagnostics;
using Xunit;

namespace Kuestenlogik.Surgewave.Build.Tests;

/// <summary>
/// The Kafka protocol stays out of every project that does not declare it (#130). Runs the target of
/// Directory.Build.targets on real projects, with the resolved references a compile edge would bring.
/// </summary>
public sealed class KafkaProtocolReferenceTests : IDisposable
{
    private readonly string _directory = Directory.CreateTempSubdirectory("surgewave-edge-").FullName;

    public void Dispose() => Directory.Delete(_directory, recursive: true);

    [Theory]
    [InlineData("Client", "Kuestenlogik.Surgewave.Client.Kafka")]
    [InlineData("Client", "Kuestenlogik.Surgewave.Protocol.Kafka")]
    [InlineData("Broker", "Kuestenlogik.Surgewave.Protocol.Kafka")]
    public async Task AProjectThatDoesNotDeclareTheKafkaProtocol_FailsToBuildWithIt(string project, string reference)
    {
        var (exitCode, output) = await RunTargetAsync(project, reference);

        Assert.NotEqual(0, exitCode);
        Assert.Contains("error SURGEWAVE0130", output, StringComparison.Ordinal);
        Assert.Contains($"Kuestenlogik.Surgewave.{project} references {reference}", output, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("Client.Kafka", "Kuestenlogik.Surgewave.Protocol.Kafka")]
    [InlineData("Client", "Kuestenlogik.Surgewave.Protocol.Native")]
    public async Task ADeclaredReference_AndAnyOtherOne_AreFine(string project, string reference)
    {
        var (exitCode, output) = await RunTargetAsync(project, reference);

        Assert.True(exitCode == 0, output);
    }

    private async Task<(int ExitCode, string Output)> RunTargetAsync(string project, string reference)
    {
        var references = Path.Combine(_directory, "references.targets");
        await File.WriteAllTextAsync(references,
            $"""<Project><ItemGroup><ReferencePath Include="{Path.Combine(_directory, reference + ".dll")}" /></ItemGroup></Project>""",
            TestContext.Current.CancellationToken);

        var name = $"Kuestenlogik.Surgewave.{project}";
        var start = new ProcessStartInfo("dotnet")
        {
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            WorkingDirectory = RepositoryRoot(),
        };
        foreach (var argument in new[]
        {
            "msbuild", Path.Combine("src", name, name + ".csproj"), "-nologo", "-nodeReuse:false", "-t:ForbidUndeclaredKafkaProtocol",
            $"-p:CustomAfterMicrosoftCommonTargets={references}",
        })
        {
            start.ArgumentList.Add(argument);
        }

        using var process = Process.Start(start)!;
        var output = process.StandardOutput.ReadToEndAsync(TestContext.Current.CancellationToken);
        var errors = process.StandardError.ReadToEndAsync(TestContext.Current.CancellationToken);
        await process.WaitForExitAsync(TestContext.Current.CancellationToken);
        return (process.ExitCode, await output + await errors);
    }

    private static string RepositoryRoot()
    {
        for (var directory = new DirectoryInfo(AppContext.BaseDirectory); directory is not null; directory = directory.Parent)
        {
            if (File.Exists(Path.Combine(directory.FullName, "Kuestenlogik.Surgewave.slnx")))
                return directory.FullName;
        }

        throw new InvalidOperationException("The tests run outside of the repository.");
    }
}
