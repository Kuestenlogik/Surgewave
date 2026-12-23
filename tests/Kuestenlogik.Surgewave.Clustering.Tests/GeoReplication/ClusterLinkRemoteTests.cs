using System.Security.Cryptography;
using System.Text;
using Kuestenlogik.Surgewave.Core.Security;
using Kuestenlogik.Surgewave.Clustering.GeoReplication;
using Kuestenlogik.Surgewave.Clustering.GeoReplication.Remote;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Storage.Engine.Memory;
using Kuestenlogik.Surgewave.Testing;
using Kuestenlogik.Surgewave.Transport.Tcp;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Clustering.Tests.GeoReplication;

/// <summary>What a cluster link needs to speak to the remote cluster, and to be there again after a restart (#7).</summary>
[Trait("Category", TestCategories.Unit)]
public sealed class ClusterLinkRemoteTests
{
    // The exchange of RFC 7677, section 3.
    private const string ServerFirst = "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096";

    [Fact]
    public void ScramIsThatOfTheRfc()
    {
        var scram = new ScramClient("SCRAM-SHA-256", "user", "pencil", nonce: "rOprNGfwEbeRWgbNEkqO");

        Assert.Equal("n,,n=user,r=rOprNGfwEbeRWgbNEkqO", Encoding.UTF8.GetString(scram.First()));
        Assert.Equal(
            "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=",
            Encoding.UTF8.GetString(scram.Final(Encoding.UTF8.GetBytes(ServerFirst))));
        scram.Verify("v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4="u8);
        Assert.Throws<CryptographicException>(() => scram.Verify("v=AAAA"u8));
    }

    [Theory]
    [InlineData("r=another,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096")]
    [InlineData("r=mine-and-theirs,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=1")]
    public void AChallengeThatWouldGiveThePasswordAway_IsNotAnswered(string challenge)
        => Assert.Throws<CryptographicException>(
            () => new ScramClient("SCRAM-SHA-512", "user", "pencil", nonce: "mine").Final(Encoding.UTF8.GetBytes(challenge)));

    [Fact]
    public void BootstrapServers_AreHostsWithOrWithoutAPort()
        => Assert.Equal(
            [new RemoteEndpoint("a", 1), new RemoteEndpoint("b", 9092), new RemoteEndpoint("::1", 2), new RemoteEndpoint("::1", 9092)],
            RemoteEndpoint.Parse("a:1, b,[::1]:2,[::1]"));

    [Fact]
    public async Task ALinkMadeAtRuntime_AndThatItIsPaused_AreThereAgainWithANewManager()
    {
        var ct = TestContext.Current.CancellationToken;
        using var logs = new LogManager(
            Path.Combine(Path.GetTempPath(), $"surgewave-links-{Guid.NewGuid():N}"), new MemoryLogSegmentFactory());
        ClusterLinkConfig[] configured = [new() { LinkId = "configured", RemoteBootstrapServers = "127.0.0.1:1" }];
        await using (var links = Manager(logs))
        {
            await links.StartAsync(configured, ct);
            // Nothing listens there: the link is made, and says so.
            var made = await links.CreateLinkAsync(
                new ClusterLinkConfig { LinkId = "made", RemoteBootstrapServers = "127.0.0.1:1", TopicPrefix = "west." }, ct);
            Assert.Equal(ClusterLinkState.Error, made.State);
            Assert.NotNull(made.ErrorMessage);
            await links.PauseLinkAsync("made", ct);
            await links.PauseLinkAsync("configured", ct);
            await Assert.ThrowsAsync<InvalidOperationException>(() => links.RemoveLinkAsync("configured", ct));
            await Assert.ThrowsAsync<ArgumentException>(() => links.CreateLinkAsync(
                new ClusterLinkConfig { LinkId = "secret", RemoteBootstrapServers = "127.0.0.1:1", SaslPassword = "p" }, ct));
        }

        await using (var links = Manager(logs))
        {
            await links.StartAsync(configured, ct);
            Assert.Equal(["configured", "made"], links.GetAllLinks().Select(l => l.LinkId));
            Assert.All(links.GetAllLinks(), l => Assert.Equal(ClusterLinkState.Paused, l.State));
            await links.RemoveLinkAsync("made", ct);
            Assert.Equal(["configured"], links.GetAllLinks().Select(l => l.LinkId));
        }

        await using var without = Manager(logs);
        await without.StartAsync([], ct);
        Assert.Empty(without.GetAllLinks());
    }

    private static ClusterLinkManager Manager(LogManager logs) => new(logs, new TcpPeerTransport(), metrics: null, NullLogger.Instance);
}
