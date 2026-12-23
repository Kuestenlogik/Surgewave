using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Runtime;
using Kuestenlogik.Surgewave.Transport;
using Kuestenlogik.Surgewave.Transport.Tcp;
using Microsoft.Extensions.Configuration;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests;

/// <summary>
/// Every op code of the native protocol, sent to a broker with ACLs by a client without any right, and to a broker with
/// users by a client that did not sign in. The native port asked for neither and did
/// everything for everybody. An op code added later is in the enumeration and so in this test.
/// </summary>
public sealed class NativeRequestsWithoutRightsTests(NativeRequestsWithoutRightsTests.Brokers brokers)
    : IClassFixture<NativeRequestsWithoutRightsTests.Brokers>
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(30);

    /// <summary>Empty names and zeros: what every handler can read, and no rule covers.</summary>
    private static readonly byte[] NamesNothing = new byte[128];

    public static TheoryData<SurgewaveOpCode> EveryOpCode => [.. Enum.GetValues<SurgewaveOpCode>().Distinct()];

    /// <summary>What takes no right, and why.</summary>
    private static string? OpenBecause(SurgewaveOpCode operation) => operation switch
    {
        SurgewaveOpCode.Ping or SurgewaveOpCode.Authenticate => "comes before a client can have a right",
        SurgewaveOpCode.GetClusterInfo or SurgewaveOpCode.ListBrokers => "names the brokers a client connects to",
        SurgewaveOpCode.GetMetadata or SurgewaveOpCode.ListTopics or SurgewaveOpCode.ListGroups or SurgewaveOpCode.GetLagSummary
            or SurgewaveOpCode.ListTransactions or SurgewaveOpCode.KvListBuckets => "the list leaves out what the client may not see",
        SurgewaveOpCode.Unsubscribe or SurgewaveOpCode.StreamAck => "is about a subscription of its own connection",
        SurgewaveOpCode.ListSubjects or SurgewaveOpCode.GetSubjectVersions or SurgewaveOpCode.GetSchemaById
            or SurgewaveOpCode.GetSchemaByVersion or SurgewaveOpCode.GetSchemaTypes or SurgewaveOpCode.CheckCompatibility
            or SurgewaveOpCode.GetCompatibilityConfig => "schemas are for all who read and write",
        SurgewaveOpCode.InitProducerId => "without a transactional id it only numbers the client's records",
        SurgewaveOpCode.DescribeTransactions => "the request of this test asks about none; one that does takes the right on each",
        SurgewaveOpCode.CrossTopicTxnBegin or SurgewaveOpCode.CrossTopicTxnCommit or SurgewaveOpCode.CrossTopicTxnAbort
            => "the writes in it are asked for",
        _ => null,
    };

    [Theory]
    [MemberData(nameof(EveryOpCode))]
    public async Task AClientWithoutAnyRightIsRefused(SurgewaveOpCode operation)
    {
        var error = await AskAsync(brokers.WithAcls, operation);

        if (OpenBecause(operation) is null)
            Assert.True(error is SurgewaveErrorCode.AuthorizationFailed or SurgewaveErrorCode.GroupAuthorizationFailed, $"{operation} was answered with {error}");
        else
            Assert.False(error is SurgewaveErrorCode.AuthorizationFailed or SurgewaveErrorCode.GroupAuthorizationFailed, $"{operation} was refused");
    }

    [Theory]
    [MemberData(nameof(EveryOpCode))]
    public async Task AClientThatDidNotSignInIsRefused(SurgewaveOpCode operation)
    {
        var error = await AskAsync(brokers.WithUsers, operation);

        // Signing in with a mechanism of no name fails too.
        Assert.Equal(operation == SurgewaveOpCode.Ping ? SurgewaveErrorCode.None : SurgewaveErrorCode.AuthenticationFailed, error);
    }

    private static async Task<SurgewaveErrorCode> AskAsync(SurgewaveRuntime broker, SurgewaveOpCode operation)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var client = new TcpTransport(new TransportOptions { Host = "127.0.0.1", Port = broker.Port, EnableCompression = false });
        await client.ConnectAsync(ct).AsTask().WaitAsync(Bound, ct);
        var (header, _) = await client.SendRequestAsync(operation, NamesNothing, compress: false, ct).AsTask().WaitAsync(Bound, ct);
        return header.ErrorCode;
    }

    /// <summary>One broker with ACLs that gives nobody a right, and one with users that has no ACLs.</summary>
    public sealed class Brokers : IAsyncLifetime
    {
        public SurgewaveRuntime WithAcls { get; private set; } = null!;
        public SurgewaveRuntime WithUsers { get; private set; } = null!;

        public async ValueTask InitializeAsync()
        {
            WithAcls = await StartAsync(new() { ["Security:AclEnabled"] = "true" });
            WithUsers = await StartAsync(new() { ["Security:SaslEnabled"] = "true", ["Security:Users:0"] = "admin:admin-word" });
        }

        public async ValueTask DisposeAsync()
        {
            await WithAcls.DisposeAsync();
            await WithUsers.DisposeAsync();
        }

        private static Task<SurgewaveRuntime> StartAsync(Dictionary<string, string?> settings) => SurgewaveRuntime.CreateBuilder()
            .WithPort(0)
            .WithStorageEngine(StorageEngines.Memory)
            .WithConfiguration(new ConfigurationBuilder().AddInMemoryCollection(settings).Build())
            .Build()
            .StartAsync();
    }
}
