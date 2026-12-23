using System.Reflection;
using Kuestenlogik.Surgewave.Client.Abstractions;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Client.Tests;

/// <summary>
/// The contracts are a package of their own (#115), and what was compiled when they were still in the client keeps running.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class ContractPackageTests
{
    private static readonly Assembly Contracts = typeof(ISurgewaveClient).Assembly;
    private static readonly Assembly Client = typeof(SurgewaveClient).Assembly;

    // Were never in the client.
    private static readonly HashSet<Type> New = [typeof(ISurgewaveClientProvider), typeof(SurgewaveClientSettings), typeof(BrokerAuthenticationException)];

    [Fact]
    public void TheClientForwardsEveryTypeThatHasMoved()
    {
        var forwarded = Client.GetForwardedTypes().ToHashSet();

        Assert.Empty(Contracts.GetExportedTypes()
            .Where(type => !type.IsNested && !New.Contains(type) && !forwarded.Contains(type))
            .Select(type => type.FullName));
    }

    [Fact]
    public void ATypeIsFoundUnderItsFormerAssembly() =>
        Assert.Same(typeof(ISurgewaveClient), Type.GetType("Kuestenlogik.Surgewave.Client.Abstractions.ISurgewaveClient, Kuestenlogik.Surgewave.Client"));

    [Fact]
    public void TheContractsDoNotReferenceTheClient() =>
        Assert.DoesNotContain(Client.GetName().Name, Contracts.GetReferencedAssemblies().Select(name => name.Name));
}
