using System.Reflection;
using Kuestenlogik.Surgewave.Client.Consumer;
using Kuestenlogik.Surgewave.Hosting;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace Kuestenlogik.Surgewave.Client.Tests;

/// <summary>Producers and consumers from a service collection, without the broker that the package of the methods brought (#146).</summary>
public sealed class ClientHostingTests
{
    [Fact]
    public async Task ProducerConsumerAndFactoryComeFromTheContainer()
    {
        await using var services = new ServiceCollection()
            .AddSurgewaveProducer<string, string>(o => o.BootstrapServers = "localhost:9092")
            .AddSurgewaveConsumer<string, string>(o => (o.BootstrapServers, o.GroupId) = ("localhost:9092", "workers"))
            .AddSurgewaveProducerFactory<string, string>(o => o.BootstrapServers = "localhost:9092")
            .BuildServiceProvider();

        Assert.Same(services.GetRequiredService<SurgewaveProducer<string, string>>(), services.GetRequiredService<SurgewaveProducer<string, string>>());
        Assert.NotNull(services.GetRequiredService<SurgewaveConsumer<string, string>>());
        await using var produced = services.GetRequiredService<ISurgewaveProducerFactory<string, string>>().CreateProducer();
        Assert.NotSame(services.GetRequiredService<SurgewaveProducer<string, string>>(), produced);
    }

    [Fact]
    public void ThePackageBringsNoBroker()
    {
        var seen = new HashSet<string>(StringComparer.Ordinal);
        var next = new Queue<AssemblyName>(typeof(SurgewaveClientExtensions).Assembly.GetReferencedAssemblies());
        while (next.TryDequeue(out var name))
        {
            if (name.Name?.StartsWith("Kuestenlogik.", StringComparison.Ordinal) != true || !seen.Add(name.Name))
                continue;
            foreach (var reference in Assembly.Load(name).GetReferencedAssemblies())
                next.Enqueue(reference);
        }

        Assert.Contains("Kuestenlogik.Surgewave.Client", seen);
        Assert.DoesNotContain(seen, n => n.Contains(".Broker", StringComparison.Ordinal) || n.EndsWith(".Runtime", StringComparison.Ordinal)
            || n.Contains(".Protocol.Kafka", StringComparison.Ordinal) || n.Contains(".Schema.Registry", StringComparison.Ordinal));
    }
}
