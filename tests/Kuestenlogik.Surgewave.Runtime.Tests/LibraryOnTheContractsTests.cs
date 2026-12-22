using Kuestenlogik.Surgewave.Client.Library;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Runtime.Tests;

/// <summary>
/// A library that references the contracts of the client alone works against a broker with the client that the
/// application brings (#115).
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class LibraryOnTheContractsTests
{
    [Fact]
    public async Task ItSendsAndReadsWithTheClientOfTheApplication()
    {
        var ct = TestContext.Current.CancellationToken;
        Assert.DoesNotContain("Kuestenlogik.Surgewave.Client", typeof(Mailbox).Assembly.GetReferencedAssemblies().Select(name => name.Name));

        await using var broker = await SurgewaveRuntime.CreateBuilder()
            .WithStorageEngine(StorageEngines.Memory)
            .WithAutoCreateTopics(true)
            .Build()
            .StartAsync(ct);
        await using var mailbox = await Mailbox.OpenAsync($"127.0.0.1:{broker.Port}", "letters", ct);

        var offset = await mailbox.PutAsync("anna", "hello", ct);
        var letter = await mailbox.TakeAsync(offset, ct);

        Assert.Equal(("anna", "hello"), (letter?.Key, letter?.Value));
    }
}
