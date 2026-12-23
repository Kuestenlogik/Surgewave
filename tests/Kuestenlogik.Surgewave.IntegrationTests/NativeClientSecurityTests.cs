using Kuestenlogik.Surgewave.Client;
using Kuestenlogik.Surgewave.Client.Consumer;
using Kuestenlogik.Surgewave.Client.Native;
using Kuestenlogik.Surgewave.Client.Native.Commands;
using Kuestenlogik.Surgewave.Client.Native.Operations.Admin;
using Kuestenlogik.Surgewave.Client.Security;
using Kuestenlogik.Surgewave.Protocol.Native;
using Kuestenlogik.Surgewave.Runtime;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Configuration;
using Xunit;

namespace Kuestenlogik.Surgewave.IntegrationTests;

/// <summary>The native client on a broker with users and ACLs, as the Kafka clients meet it in <see cref="EmbeddedBrokerSecurityTests"/>.</summary>
[Trait("Category", TestCategories.Integration)]
public sealed class NativeClientSecurityTests
{
    [Theory(Timeout = 60_000)]
    [InlineData("PLAIN")]
    [InlineData("SCRAM-SHA-256")]
    [InlineData("SCRAM-SHA-512")]
    public async Task AUserSignsIn_AndNobodyElse(string mechanism)
    {
        var ct = TestContext.Current.CancellationToken;
        await using var broker = await StartAsync(new() { ["Security:SaslMechanisms:0"] = mechanism });

        await using var user = Client(broker, "app", "app-word", mechanism);
        await user.ConnectAsync(ct);
        await user.Topics.CreateAsync("orders", 1, cancellationToken: ct);
        await user.Messaging.SendAsync("orders", 0, "k", "v", ct);
        Assert.Single((await user.Messaging.ReceiveAsync("orders", 0, 0, cancellationToken: ct)).Messages);

        await using var stranger = Client(broker, "app", "another-word", mechanism);
        await Assert.ThrowsAsync<BrokerAuthenticationException>(() => stranger.ConnectAsync(ct));

        await using var unknown = Client(broker, "nobody", "app-word", mechanism);
        await Assert.ThrowsAsync<BrokerAuthenticationException>(() => unknown.ConnectAsync(ct));

        await using var guest = new SurgewaveNativeClient(broker.BootstrapServers);
        await guest.ConnectAsync(ct);
        var refused = await Assert.ThrowsAsync<SurgewaveProtocolException>(() => guest.Topics.ListAsync(ct));
        Assert.Equal(SurgewaveErrorCode.AuthenticationFailed, refused.ErrorCode);
    }

    [Fact(Timeout = 60_000)]
    public async Task AMechanismTheBrokerHasNot_IsNamedAsTheReason()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var broker = await StartAsync(new() { ["Security:SaslMechanisms:0"] = "SCRAM-SHA-512" });
        await using var client = Client(broker, "app", "app-word", "PLAIN");

        var refused = await Assert.ThrowsAsync<BrokerAuthenticationException>(() => client.ConnectAsync(ct));

        Assert.Contains("SCRAM-SHA-512", refused.Message, StringComparison.Ordinal);
    }

    /// <summary>Producer and consumer of the client library sign in on each connection of their own.</summary>
    [Fact(Timeout = 60_000)]
    public async Task ProducerAndConsumerOfTheClientSignInToo()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var broker = await StartAsync([]);
        await using var client = await new SurgewaveClientBuilder(broker.BootstrapServers)
            .UseSurgewaveProtocol().WithSasl(SaslMechanism.Plain, "app", "app-word").BuildAsync(ct);
        await using (var admin = Client(broker, "admin", "admin-word"))
        {
            await admin.ConnectAsync(ct);
            await admin.Topics.CreateAsync("orders", 1, cancellationToken: ct);
        }

        await using (var producer = client.CreateProducer<string, string>())
            await producer.ProduceAsync("orders", "k", "v", ct);

        await using var consumer = client.CreateConsumer<string, string>(o => { o.GroupId = "app-group"; o.AutoOffsetReset = AutoOffsetReset.Earliest; });
        consumer.Subscribe("orders");
        ConsumeResult<string, string>? read = null;
        while (read is null)
            read = await consumer.ConsumeAsync(TimeSpan.FromSeconds(1), ct);
        Assert.Equal("v", read.Value);
    }

    /// <summary>
    /// With the rights of an ordinary application, and nothing beyond them. The rules are given over the native protocol,
    /// which answered that the broker had no ACLs, whether it had or not.
    /// </summary>
    [Fact(Timeout = 60_000)]
    public async Task AnApplicationHasTheRightsItWasGiven_AndNoOthers()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var broker = await StartAsync(new() { ["Security:AclEnabled"] = "true", ["Security:SuperUsers:0"] = "User:admin" });
        await using var admin = Client(broker, "admin", "admin-word");
        await admin.ConnectAsync(ct);
        await admin.Topics.CreateAsync("orders", 1, cancellationToken: ct);
        await admin.Topics.CreateAsync("salaries", 1, cancellationToken: ct);
        await admin.Groups.CommitOffsetAsync("payroll", "", -1, "salaries", 0, 0, cancellationToken: ct);
        var made = await admin.Admin.CreateAclsAsync([
            Allow(AclResourceType.Topic, "orders", AclOperation.Read), Allow(AclResourceType.Topic, "orders", AclOperation.Write),
            Allow(AclResourceType.Topic, "_kv_settings", AclOperation.All), Allow(AclResourceType.Group, "app-group", AclOperation.Read),
        ], ct);
        Assert.All(made, m => Assert.Equal(SurgewaveErrorCode.None, m.ErrorCode));

        await using var app = Client(broker, "app", "app-word");
        await app.ConnectAsync(ct);

        // What it may.
        await app.Messaging.SendAsync("orders", 0, "k", "v", ct);
        Assert.Single((await app.Messaging.ReceiveAsync("orders", 0, 0, cancellationToken: ct)).Messages);
        await app.Groups.CommitOffsetAsync("app-group", "", -1, "orders", 0, 1, cancellationToken: ct);
        Assert.Equal(1, await app.Groups.FetchOffsetAsync("app-group", "orders", 0, ct));

        // What it does not see.
        Assert.Equal(["orders"], (await app.Topics.ListAsync(ct)).Select(t => t.Name));
        Assert.DoesNotContain(await app.Groups.ListAsync(ct), g => g.GroupId == "payroll");
        Assert.DoesNotContain((await app.Groups.GetLagSummaryAsync(ct)).Groups, g => g.GroupId == "payroll");

        // What it may not, one of each kind.
        await RefusedAsync(() => app.Messaging.SendAsync("salaries", 0, "k", "v", ct));
        await RefusedAsync(() => app.Messaging.ReceiveAsync("salaries", 0, 0, cancellationToken: ct));
        await RefusedAsync(() => app.Messaging.GetLatestOffsetAsync("salaries", 0, ct));
        await RefusedAsync(() => app.Messaging.SendAsync("made-by-writing", 0, "k", "v", ct));
        await RefusedAsync(() => app.Topics.CreateAsync("mine", 1, cancellationToken: ct));
        await RefusedAsync(() => app.Topics.DeleteAsync("orders", ct));
        await RefusedAsync(() => app.Groups.CommitOffsetAsync("app-group", "", -1, "salaries", 0, 1, cancellationToken: ct));
        await RefusedAsync(() => app.Groups.CommitOffsetAsync("payroll", "", -1, "orders", 0, 1, cancellationToken: ct), SurgewaveErrorCode.GroupAuthorizationFailed);
        await RefusedAsync(() => app.Groups.DeleteAsync("payroll", ct), SurgewaveErrorCode.GroupAuthorizationFailed);
        await RefusedAsync(() => app.Admin.CreateAclsAsync([Allow(AclResourceType.Topic, "salaries", AclOperation.All)], ct));

        Assert.Equal(["orders", "salaries"], (await admin.Topics.ListAsync(ct)).Select(t => t.Name).Where(n => !n.StartsWith('_')).Order());
        Assert.Equal(0, await admin.Groups.FetchOffsetAsync("payroll", "salaries", 0, ct));
    }

    /// <summary>The numbers the client sends are those the broker reads: an entry that allowed was taken for one that denies.</summary>
    [Fact(Timeout = 60_000)]
    public async Task ARuleIsListedAndDeletedAsItWasMade()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var broker = await StartAsync(new() { ["Security:AclEnabled"] = "true", ["Security:SuperUsers:0"] = "User:admin" });
        await using var admin = Client(broker, "admin", "admin-word");
        await admin.ConnectAsync(ct);
        var rules = (
            from type in Enum.GetValues<AclResourceType>().Where(t => t > AclResourceType.Any)
            from pattern in Enum.GetValues<AclPatternType>().Where(t => t > AclPatternType.Any)
            from operation in Enum.GetValues<AclOperation>().Where(t => t > AclOperation.Any)
            from permission in Enum.GetValues<AclPermission>().Where(t => t > AclPermission.Any)
            select new AclEntry
            {
                ResourceType = type, ResourceName = "a-name", PatternType = pattern, Principal = "User:app", Host = "*",
                Operation = operation, Permission = permission,
            }).ToList();

        Assert.All(await admin.Admin.CreateAclsAsync(rules, ct), m => Assert.Equal(SurgewaveErrorCode.None, m.ErrorCode));

        var listed = await admin.Admin.DescribeAclsAsync(cancellationToken: ct);
        Assert.Equal(rules.ToHashSet(), listed.Acls.ToHashSet());
        using (var kafka = new Confluent.Kafka.AdminClientBuilder(new Confluent.Kafka.AdminClientConfig
        {
            BootstrapServers = broker.BootstrapServers, SecurityProtocol = Confluent.Kafka.SecurityProtocol.SaslPlaintext,
            SaslMechanism = Confluent.Kafka.SaslMechanism.Plain, SaslUsername = "admin", SaslPassword = "admin-word",
        }).Build())
        {
            var topics = await kafka.DescribeAclsAsync(new()
            {
                PatternFilter = new() { Type = Confluent.Kafka.Admin.ResourceType.Topic, ResourcePatternType = Confluent.Kafka.Admin.ResourcePatternType.Prefixed },
                EntryFilter = new() { Operation = Confluent.Kafka.Admin.AclOperation.Read, PermissionType = Confluent.Kafka.Admin.AclPermissionType.Allow },
            });
            Assert.Equal("a-name", Assert.Single(topics.AclBindings).Pattern.Name);
        }

        var deleted = await admin.Admin.DeleteAclsAsync(permission: AclPermission.Deny, cancellationToken: ct);
        Assert.All(deleted.DeletedAcls, d => Assert.Equal(AclPermission.Deny, d.Permission));
        Assert.Equal(
            rules.Where(r => r.Permission == AclPermission.Allow).ToHashSet(),
            (await admin.Admin.DescribeAclsAsync(cancellationToken: ct)).Acls.ToHashSet());
    }

    private static async Task RefusedAsync(Func<Task> request, SurgewaveErrorCode code = SurgewaveErrorCode.AuthorizationFailed)
    {
        var refused = await Assert.ThrowsAnyAsync<Exception>(request);
        Assert.True(refused is SurgewaveProtocolException or ProtocolException, refused.ToString());
        Assert.Contains($"{code}", refused.Message, StringComparison.Ordinal);
    }

    private static AclEntry Allow(AclResourceType type, string name, AclOperation operation) => new()
    {
        ResourceType = type, ResourceName = name, PatternType = AclPatternType.Literal,
        Principal = "User:app", Host = "*", Operation = operation, Permission = AclPermission.Allow,
    };

    private static SurgewaveNativeClient Client(SurgewaveRuntime broker, string user, string password, string mechanism = "PLAIN")
        => new(broker.BootstrapServers) { Sasl = SaslOptions.From(mechanism, user, password) };

    private static Task<SurgewaveRuntime> StartAsync(Dictionary<string, string?> settings)
    {
        settings["Security:SaslEnabled"] = "true";
        settings["Security:Users:0"] = "admin:admin-word";
        settings["Security:Users:1"] = "app:app-word";
        return SurgewaveRuntime.CreateBuilder()
            .WithConfiguration(new ConfigurationBuilder().AddInMemoryCollection(settings).Build())
            .Build()
            .StartAsync(TestContext.Current.CancellationToken);
    }
}
