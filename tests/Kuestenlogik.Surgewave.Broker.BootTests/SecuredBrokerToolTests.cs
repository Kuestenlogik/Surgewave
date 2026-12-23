using Kuestenlogik.Surgewave.Client;
using Kuestenlogik.Surgewave.Client.Native;
using Kuestenlogik.Surgewave.Client.Security;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.BootTests;

/// <summary>
/// The shipped broker with users and ACLs, and what comes with it and speaks the native protocol: the tool of the operator
/// and the embedded Connect worker, each signed in as a user of its own.
/// </summary>
[Trait("Category", "Integration")]
public sealed class SecuredBrokerToolTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("surgewave-secured-").FullName;

    [Fact(Timeout = 240_000)]
    public async Task TheToolGivesAnApplicationItsRights_AndTheConnectWorkerStartsAsItsUser()
    {
        var ct = TestContext.Current.CancellationToken;
        var ports = BrokerPorts.Reserve();
        await using var broker = await BrokerProcess.StartAsync(_dir, ports, ct,
        [
            "--Surgewave:Security:SaslEnabled=true", "--Surgewave:Security:SaslMechanisms:0=SCRAM-SHA-512",
            "--Surgewave:Security:Users:0=admin:admin-word", "--Surgewave:Security:Users:1=connect:connect-word", "--Surgewave:Security:Users:2=app:app-word",
            "--Surgewave:Security:AclEnabled=true", "--Surgewave:Security:SuperUsers:0=User:admin", "--Surgewave:Security:SuperUsers:1=User:connect",
            "--Surgewave:Connect:Enabled=true", "--Surgewave:Connect:SaslMechanism=SCRAM-SHA-512",
            "--Surgewave:Connect:SaslUsername=connect", "--Surgewave:Connect:SaslPassword=connect-word",
        ]);
        Assert.True(await ClientDrive.UntilAsync(
            () => Task.FromResult(broker.Log.Contains(BrokerProcess.ConnectStartedLine, StringComparison.Ordinal)), TimeSpan.FromSeconds(60), ct), broker.Dump());

        string[] address = ["--bootstrap-server", $"127.0.0.1:{ports.Kafka}"];
        string[] admin = [.. address, "--sasl-mechanism", "SCRAM-SHA-512", "--sasl-username", "admin", "--sasl-password", "admin-word"];

        var guest = await SurgewaveCli.RunAsync(ct, ["topics", "list", .. address]);
        Assert.True(guest.ExitCode != 0 && guest.Output.Contains("Sign in first", StringComparison.Ordinal), guest.Output);
        var stranger = await SurgewaveCli.RunAsync(ct, ["topics", "list", .. admin[..^1], "another-word"]);
        Assert.True(stranger.ExitCode != 0, stranger.Output);
        Assert.DoesNotContain("another-word", stranger.Output, StringComparison.Ordinal);

        await RunAsync("topics", "create", "orders", "--partitions", "1");
        await RunAsync("acls", "add", "--principal", "User:app", "--resource-type", "topic", "--resource", "orders", "--operation", "write");
        Assert.Contains("User:app", await RunAsync("acls", "list"), StringComparison.Ordinal);

        await using var app = new SurgewaveNativeClient($"127.0.0.1:{ports.Kafka}") { Sasl = SaslOptions.From("SCRAM-SHA-512", "app", "app-word") };
        await app.ConnectAsync(ct);
        await app.Messaging.SendAsync("orders", 0, "k", "v", ct);
        await Assert.ThrowsAsync<ProtocolException>(() => app.Messaging.ReceiveAsync("orders", 0, 0, cancellationToken: ct));

        async Task<string> RunAsync(params string[] command)
        {
            var (exitCode, output) = await SurgewaveCli.RunAsync(ct, [.. command, .. admin]);
            Assert.True(exitCode == 0, $"{string.Join(' ', command)}: {output}\n{broker.Dump()}");
            return output;
        }
    }

    /// <summary>Connect is on by default: a broker that is secured without a user for it stopped as soon as it had started.</summary>
    [Theory(Timeout = 240_000)]
    [InlineData("SaslEnabled")]
    [InlineData("AclEnabled")]
    public async Task WithoutAUserForConnect_ConnectStaysOff_AndTheBrokerServes(string security)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var broker = await BrokerProcess.StartAsync(_dir, ct, $"--Surgewave:Security:{security}=true", "--Surgewave:Security:Users:0=admin:admin-word");

        await broker.WaitForLineAsync("The Connect worker is off", ct);
        using var http = new HttpClient { BaseAddress = new Uri($"http://127.0.0.1:{broker.RestPort}") };
        using var connectors = await http.GetAsync("/v3/connectors", ct);
        Assert.Equal(System.Net.HttpStatusCode.ServiceUnavailable, connectors.StatusCode);
        Assert.Contains("Surgewave:Connect:SaslUsername", await connectors.Content.ReadAsStringAsync(ct), StringComparison.Ordinal);
        using var health = await http.GetAsync("/health", ct);
        Assert.Equal(System.Net.HttpStatusCode.OK, health.StatusCode);
    }

    public void Dispose()
    {
        try
        {
            Directory.Delete(_dir, recursive: true);
        }
        catch (IOException)
        {
            // The broker's files are gone a moment later.
        }
    }
}
