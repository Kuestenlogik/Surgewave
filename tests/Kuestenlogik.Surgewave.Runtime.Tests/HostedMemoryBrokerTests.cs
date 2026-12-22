using Kuestenlogik.Surgewave.Hosting;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit;

namespace Kuestenlogik.Surgewave.Runtime.Tests;

/// <summary>
/// Brokers embedded with <c>builder.AddSurgewave()</c> and memory storage (#292). Each wrote its cluster id to
/// <c>surgewave-data</c> under the working directory: started together, one failed on the other's temporary file, and
/// started one after the other they shared a cluster id nobody had given them.
/// </summary>
[Trait("Category", TestCategories.Integration)]
public sealed class HostedMemoryBrokerTests
{
    [Fact(Timeout = 120_000)]
    public async Task BrokersOfOneProcess_StartTogether_EachItsOwnCluster()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        var hosts = Enumerable.Range(0, 4).Select(_ => Build(options => options.Storage = "Memory")).ToList();
        string[] directories;
        try
        {
            await Task.WhenAll(hosts.Select(host => host.StartAsync(cancellationToken)));

            var runtimes = hosts.Select(host => host.Services.GetRequiredService<SurgewaveRuntime>()).ToList();
            directories = [.. runtimes.Select(runtime => runtime.DataDirectory)];
            Assert.Equal(hosts.Count, runtimes.Select(ClusterIdOf).Distinct().Count());
            Assert.Equal(hosts.Count, directories.Distinct().Count());
        }
        finally
        {
            foreach (var host in hosts)
            {
                await host.StopAsync(CancellationToken.None);
                host.Dispose();
            }
        }

        Assert.All(directories, directory => Assert.False(Directory.Exists(directory), $"{directory} was left behind"));
    }

    [Fact(Timeout = 120_000)]
    public async Task ADirectoryNamedInTheOptions_IsUsedAndKept()
    {
        var cancellationToken = TestContext.Current.CancellationToken;
        var directory = Directory.CreateTempSubdirectory("surgewave-hosted-").FullName;
        try
        {
            var ids = new List<string>();
            for (var start = 0; start < 2; start++)
            {
                using var host = Build(options =>
                {
                    options.Storage = "Memory";
                    options.DataDirectory = directory;
                });
                await host.StartAsync(cancellationToken);
                ids.Add(ClusterIdOf(host.Services.GetRequiredService<SurgewaveRuntime>()));
                await host.StopAsync(cancellationToken);
            }

            Assert.Equal(ids[0], ids[1]);
            Assert.Equal(ids[0], await File.ReadAllTextAsync(Path.Combine(directory, "cluster.id"), cancellationToken));
        }
        finally
        {
            Directory.Delete(directory, recursive: true);
        }
    }

    private static string ClusterIdOf(SurgewaveRuntime runtime) =>
        File.ReadAllText(Path.Combine(runtime.DataDirectory, "cluster.id"));

    private static IHost Build(Action<SurgewaveOptions> configure)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.AddSurgewave(options =>
        {
            options.Port = 0;
            configure(options);
        });
        return builder.Build();
    }
}
