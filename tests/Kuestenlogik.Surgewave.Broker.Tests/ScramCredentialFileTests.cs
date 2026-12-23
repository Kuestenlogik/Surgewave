using System.Security.Cryptography;
using Kuestenlogik.Surgewave.Broker.Security;
using Kuestenlogik.Surgewave.Protocol.Kafka;
using Kuestenlogik.Surgewave.Protocol.Kafka.Handlers;
using Kuestenlogik.Surgewave.Protocol.Kafka.Requests;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests;

/// <summary>What <c>AlterUserScramCredentials</c> changed is kept in <c>Security:ScramCredentialsFile</c>, or is refused.</summary>
[Trait("Category", TestCategories.Unit)]
public sealed class ScramCredentialFileTests : IDisposable
{
    private const string Sha256 = "SCRAM-SHA-256";
    private const string Sha512 = "SCRAM-SHA-512";

    private readonly string _directory = Directory.CreateTempSubdirectory("surgewave-scram-").FullName;

    private string FilePath => Path.Combine(_directory, "access", "scram");

    public void Dispose() => Directory.Delete(_directory, recursive: true);

    [Fact]
    public async Task UsersAddedChangedAndRemovedAreSoAfterARestart()
    {
        var (handler, _) = Start();
        Assert.All(await AlterAsync(handler, ["a:b%", "kept", "gone"], []), code => Assert.Equal(ErrorCode.None, code));
        Assert.All(await AlterAsync(handler, [], ["gone"]), code => Assert.Equal(ErrorCode.None, code));

        var (_, store) = Start("kept");

        Assert.Equal(["a:b%", "kept"], store.ListUsers().Order(StringComparer.Ordinal));
        // The one of the configuration has a random salt: what was set later counts.
        Assert.True(store.TryGetCredential("kept", out var credential));
        Assert.Equal(new byte[16], credential.Salt);
        Assert.Equal(5000, credential.Iterations);
    }

    [Fact]
    public async Task TheMechanismsAreKeptApart()
    {
        var (handler, _) = Start();
        await AlterAsync(handler, ["shop"], []);

        var other = new ScramCredentialStore(hashAlgorithm: HashAlgorithmName.SHA512);
        new ScramCredentialFile(FilePath).LoadInto(other, Sha512);

        Assert.Empty(other.ListUsers());
    }

    [Fact]
    public async Task TheUsersOfTheConfigurationAreNotWrittenDown()
    {
        var (handler, _) = Start("admin");
        await AlterAsync(handler, ["shop"], []);

        Assert.DoesNotContain("admin", await File.ReadAllTextAsync(FilePath, TestContext.Current.CancellationToken), StringComparison.Ordinal);
        if (!OperatingSystem.IsWindows())
            Assert.Equal(UnixFileMode.UserRead | UnixFileMode.UserWrite, File.GetUnixFileMode(FilePath));
    }

    [Fact]
    public async Task AChangeThatCannotBeSavedIsRefused()
    {
        var (handler, store) = Start();
        await AlterAsync(handler, ["shop"], []);
        // A directory in place of the file: neither to be deleted as one nor to be written.
        Directory.CreateDirectory(Path.Combine(FilePath + ".tmp", "x"));

        Assert.Equal([ErrorCode.KafkaStorageError, ErrorCode.KafkaStorageError], await AlterAsync(handler, ["new"], ["shop"]));

        Assert.Equal(["shop"], store.ListUsers());
        Directory.Delete(FilePath + ".tmp", recursive: true);
        Assert.Equal(ErrorCode.None, Assert.Single(await AlterAsync(handler, ["later"], [])));
        Assert.Equal(["later", "shop"], Start().Store.ListUsers().Order(StringComparer.Ordinal));
    }

    [Fact]
    public void ALineThatCannotBeReadStopsTheBroker()
    {
        Directory.CreateDirectory(Path.GetDirectoryName(FilePath)!);
        File.WriteAllText(FilePath, "SCRAM-SHA-256:shop:not base64:4096:x:x\n");

        var failure = Assert.Throws<InvalidDataException>(() => new ScramCredentialFile(FilePath));

        Assert.Contains("Line 1", failure.Message, StringComparison.Ordinal);
    }

    private (SecurityApiHandler Handler, ScramCredentialStore Store) Start(params string[] configured)
    {
        var store = new ScramCredentialStore(hashAlgorithm: HashAlgorithmName.SHA256);
        foreach (var user in configured)
            store.AddUser(user, "word");
        var file = new ScramCredentialFile(FilePath);
        file.LoadInto(store, Sha256);
        return (new SecurityApiHandler(
            new BrokerConfig { BrokerId = 1 }, saslAuthenticator: null, aclAuthorizer: null, auditLogger: null,
            NullLogger<SecurityApiHandler>.Instance, scramSha256Store: store, scramFile: file), store);
    }

    private static async Task<List<ErrorCode>> AlterAsync(SecurityApiHandler handler, string[] set, string[] remove)
    {
        var answer = (AlterUserScramCredentialsResponse)await handler.HandleAsync(
            new AlterUserScramCredentialsRequest
            {
                ApiKey = ApiKey.AlterUserScramCredentials, ApiVersion = 0, CorrelationId = 1, ClientId = "admin",
                Deletions = [.. remove.Select(name => new AlterUserScramCredentialsRequest.ScramCredentialDeletion { Name = name, Mechanism = 1 })],
                Upsertions =
                [
                    .. set.Select(name => new AlterUserScramCredentialsRequest.ScramCredentialUpsertion
                    {
                        Name = name, Mechanism = 1, Iterations = 5000, Salt = new byte[16], SaltedPassword = new byte[32],
                    }),
                ],
            },
            new RequestContext { ConnectionState = new ConnectionState("test-host"), ClientId = "admin" },
            CancellationToken.None);
        return [.. answer.Results.Select(r => r.ErrorCode)];
    }
}
