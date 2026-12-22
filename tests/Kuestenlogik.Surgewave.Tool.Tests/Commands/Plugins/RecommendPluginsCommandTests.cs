using System.CommandLine;
using System.Text.Json;
using Kuestenlogik.Surgewave.Cli;
using Kuestenlogik.Surgewave.Cli.Commands.Plugins;
using Kuestenlogik.Surgewave.Cli.Console;
using Kuestenlogik.Surgewave.Plugins.Packaging.Recommendations;
using Spectre.Console;
using Xunit;

namespace Kuestenlogik.Surgewave.Tool.Tests.Commands.Plugins;

/// <summary><c>surgewave plugins recommend</c> (#135), without the prompt and without the process it starts to install.</summary>
[Collection(ConsoleCollection.Name)]
public sealed class RecommendPluginsCommandTests : IDisposable
{
    private const string AiPlugin = "Kuestenlogik.Surgewave.AI";

    private readonly string _plugins = Directory.CreateTempSubdirectory("surgewave-recommend-").FullName;
    private readonly List<string[]> _installs = [];

    public void Dispose() => Directory.Delete(_plugins, recursive: true);

    [Fact]
    public async Task JsonNamesEachPluginAndWhetherItIsInstalled()
    {
        var (exit, output) = await RunAsync("--format", "json");

        Assert.Equal(0, exit);
        var row = JsonDocument.Parse(output).RootElement.EnumerateArray().Single(r => r.GetProperty("Id").GetString() == AiPlugin);
        Assert.Equal(
            ["Id", "DisplayName", "Category", "Description", "ProjectUrl", "IsInstalled"],
            row.EnumerateObject().Select(p => p.Name));
        Assert.False(row.GetProperty("IsInstalled").GetBoolean());
    }

    [Fact]
    public async Task PlainIsOneLineAPlugin()
    {
        var (exit, output) = await RunAsync("--format", "plain");

        Assert.Equal(0, exit);
        Assert.Contains($"{AiPlugin}\tai\tmissing", output.Split('\n', StringSplitOptions.TrimEntries));
    }

    /// <summary>An installed plugin is told by the id in its manifest, whatever its directory is called.</summary>
    [Fact]
    public async Task APluginWithTheIdInItsManifestIsInstalled()
    {
        Install(AiPlugin);

        var (_, output) = await RunAsync("--format", "plain");

        Assert.Contains($"{AiPlugin}\tai\tinstalled", output.Split('\n', StringSplitOptions.TrimEntries));
    }

    [Theory]
    [InlineData("AI", true)]
    [InlineData("databases", false)]
    public async Task TheCategoryFilters(string category, bool found)
    {
        var (exit, output) = await RunAsync("--format", "plain", "--category", category);

        Assert.Equal(0, exit);
        Assert.Equal(found, output.Contains(AiPlugin, StringComparison.Ordinal));
        Assert.Equal(!found, output.Contains($"No recommendations match category '{category}'.", StringComparison.Ordinal));
    }

    [Fact]
    public async Task ApplyInstallsWhatIsMissing()
    {
        var (exit, output) = await RunAsync("--apply", "--yes");

        Assert.Equal(0, exit);
        Assert.Equal(RecommendedPluginCatalog.Load().Count, _installs.Count);
        Assert.Contains(_installs, args => args.SequenceEqual(["plugins", "install", AiPlugin, "--source", "surgewave-ai"]));
        Assert.Contains("All missing recommendations installed.", output, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ApplyInstallsNothingTwice()
    {
        foreach (var plugin in RecommendedPluginCatalog.Load())
            Install(plugin.Id);

        var (exit, output) = await RunAsync("--apply", "--yes");

        Assert.Equal(0, exit);
        Assert.Empty(_installs);
        Assert.Contains("All recommended plugins are already installed.", output, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AFailedInstallIsAFailure()
    {
        var (exit, output) = await RunAsync(installExitCode: 7, "--apply", "--yes");

        Assert.Equal(1, exit);
        Assert.Contains($"Install failed for {AiPlugin} (exit 7).", output, StringComparison.Ordinal);
    }

    [Fact]
    public void APluginWithoutASourceIsInstalledFromTheDefaultOne()
    {
        var plugin = new RecommendedPlugin { Id = "Acme.One", DisplayName = "One", Category = "test", Description = "-", WhyRecommended = "-" };

        Assert.Equal(["plugins", "install", "Acme.One"], RecommendPluginsCommand.BuildInstallArgs(plugin));
    }

    private void Install(string id)
    {
        var directory = Directory.CreateDirectory(Path.Combine(_plugins, "dir-" + id.Length));
        File.WriteAllText(
            Path.Combine(directory.FullName, "plugin.json"),
            JsonSerializer.Serialize(new { id, name = id, version = "1.0.0", assemblies = Array.Empty<string>() }));
    }

    private Task<(int Exit, string Output)> RunAsync(params string[] args) => RunAsync(installExitCode: 0, args);

    private async Task<(int Exit, string Output)> RunAsync(int installExitCode, params string[] args)
    {
        GlobalOptions.Format.Recursive = true;
        GlobalOptions.AssumeYes.Recursive = true;
        var root = new RootCommand();
        root.Options.Add(GlobalOptions.Format);
        root.Options.Add(GlobalOptions.AssumeYes);
        root.Subcommands.Add(new RecommendPluginsCommand((install, _) =>
        {
            _installs.Add(install);
            return Task.FromResult(installExitCode);
        }));

        await using var output = new StringWriter();
        var console = AnsiConsole.Create(new AnsiConsoleSettings
        {
            Ansi = AnsiSupport.No,
            Interactive = InteractionSupport.No,
            Out = new AnsiConsoleOutput(output),
        });
        console.Profile.Width = 200;

        // An error goes to the error stream where the output is redirected, as it is in CI.
        var (before, beforeError) = (System.Console.Out, System.Console.Error);
        System.Console.SetOut(output);
        System.Console.SetError(output);
        try
        {
            using var _ = ConsoleAccessor.UseTemporary(console);
            var exit = await root.Parse(["recommend", "--directory", _plugins, .. args]).InvokeAsync(cancellationToken: TestContext.Current.CancellationToken);
            return (exit, output.ToString());
        }
        finally
        {
            System.Console.SetOut(before);
            System.Console.SetError(beforeError);
        }
    }
}

/// <summary>Tests that swap the process's console, which no other test may write to meanwhile.</summary>
[CollectionDefinition(Name, DisableParallelization = true)]
public sealed class ConsoleCollection
{
    public const string Name = "Console";
}
