using Kuestenlogik.Surgewave.Client;
using Kuestenlogik.Surgewave.Client.Abstractions;
using Kuestenlogik.Surgewave.Client.Native;
using Kuestenlogik.Surgewave.Control.Models;
using Kuestenlogik.Surgewave.Control.Services;
using Kuestenlogik.Surgewave.Control.Services.Alerting;
using Kuestenlogik.Surgewave.Control.Services.Security;
using Kuestenlogik.Surgewave.Control.Services.State;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Runtime;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Kuestenlogik.Surgewave.Control.Tests.Services;

/// <summary>
/// Several instances of Control with their roles and alerting in one topic of a broker (#67): what one changes the
/// others see, two that change something at once both succeed, and one of them evaluates the alert rules.
/// </summary>
public sealed class SharedStateTests : IAsyncLifetime
{
    private const string Key = "a-secret-that-all-of-the-instances-know";

    private readonly string _directory = Path.Combine(Path.GetTempPath(), $"surgewave-shared-{Guid.NewGuid():N}");
    private readonly List<Instance> _instances = [];
    private SurgewaveRuntime _broker = null!;

    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync() => _broker = await SurgewaveRuntime.CreateBuilder()
        .WithStorageEngine(StorageEngines.Memory)
        .Build()
        .StartAsync(Ct);

    public async ValueTask DisposeAsync()
    {
        foreach (var instance in _instances)
            await instance.DisposeAsync();
        await _broker.DisposeAsync();
        if (Directory.Exists(_directory))
            Directory.Delete(_directory, recursive: true);
    }

    [Fact]
    public async Task WhatOneInstanceChangesTheOtherSees()
    {
        var one = await StartAsync();
        var two = await StartAsync();

        Assert.True(one.Roles.SaveRole(new RoleDefinition { Name = "Ops", Permissions = ["topics.manage"] }));
        Assert.True(one.Roles.AssignRole("alice", "Ops"));
        await UntilAsync(() => two.Roles.GetPermissionsForUser("ALICE").Contains("topics.manage"));

        Assert.True(two.Roles.DeleteRole("Ops"));
        await UntilAsync(() => one.Roles.GetRolesForUser("alice").Count == 0);
        Assert.DoesNotContain(one.Roles.GetRoles(), r => r.Name == "Ops");

        // One that starts later has it from the topic, the deletion as well.
        var three = await StartAsync();
        Assert.True(three.Roles.AssignRole("bob", RolePermissions.Viewer));
        await UntilAsync(() => one.Roles.GetRolesForUser("bob").Count == 1);
        Assert.DoesNotContain(three.Roles.GetRoles(), r => r.Name == "Ops");
    }

    [Fact]
    public async Task ChangesAtTheSameTimeAreAllKept()
    {
        var one = await StartAsync();
        var two = await StartAsync();

        await Task.WhenAll(
            Task.Run(() => Assert.All(Enumerable.Range(0, 10), i => Assert.True(one.Roles.AssignRole($"one-{i}", RolePermissions.Viewer))), Ct),
            Task.Run(() => Assert.All(Enumerable.Range(0, 10), i => Assert.True(two.Roles.AssignRole($"two-{i}", RolePermissions.Viewer))), Ct),
            Task.Run(() => Assert.True(one.Roles.AssignRole("both", RolePermissions.Admin)), Ct),
            Task.Run(() => Assert.True(two.Roles.AssignRole("both", RolePermissions.Operator)), Ct));

        foreach (var instance in new[] { one, two })
        {
            await UntilAsync(() => instance.Roles.GetUserRoles().Count == 21 && instance.Roles.GetRolesForUser("both").Count == 2);
        }
    }

    [Fact]
    public async Task TheFilesOfTheFirstInstanceAreTakenOver()
    {
        Directory.CreateDirectory(_directory);
        new RoleService(new RoleStore(Path.Combine(_directory, "roles.json"))).AssignRole("alice", RolePermissions.Operator);
        var alerts = new AlertingStateDocument { Rules = { new AlertRule { Name = "Down" } } };
        Assert.True(new AlertingStore(Path.Combine(_directory, "alerts.json")).Save(alerts));

        var one = await StartAsync(_directory);
        await UntilAsync(() => one.Roles.GetRolesForUser("alice").Contains(RolePermissions.Operator));
        Assert.Equal("Down", Assert.Single(one.Alerting.GetRules()).Name);

        // A second one does not bring its files: the topic is the state now.
        Assert.True(one.Roles.RemoveRole("alice", RolePermissions.Operator));
        var two = await StartAsync(_directory);
        await UntilAsync(() => two.Alerting.HasRules);
        Assert.Empty(two.Roles.GetRolesForUser("alice"));
    }

    [Fact]
    public async Task WhoDoesNotKnowTheKeyCannotBecomeAnAdministrator()
    {
        var one = await StartAsync();
        Assert.True(one.Roles.AssignRole("alice", RolePermissions.Viewer));

        await using var client = await SurgewaveClient.Create($"127.0.0.1:{_broker.Port}").UseSurgewaveProtocol().BuildAsync(Ct);
        var messaging = client.NativeClient!.Messaging;
        var records = (await messaging.ReceiveAsync("__surgewave_control", 0, 0, cancellationToken: Ct)).Messages;
        var assignment = Assert.Single(records);
        Assert.DoesNotContain("alice", assignment.ValueString, StringComparison.OrdinalIgnoreCase);

        // Plain text, a record under another key, one of another secret, and a deletion.
        var other = new DocumentCipher("another-secret-that-is-long-enough-too");
        const string Mallory = "assignments/MALLORY/Admin";
        const string Json = """{"User":"mallory","Role":"Admin"}""";
        foreach (var value in new[] { System.Text.Encoding.UTF8.GetBytes(Json), assignment.Value, other.Seal(Mallory, Json) })
            await messaging.SendAsync("__surgewave_control", 0, System.Text.Encoding.UTF8.GetBytes(Mallory), value, cancellationToken: Ct);
        await messaging.SendAsync("__surgewave_control", 0, assignment.Key, [], cancellationToken: Ct);

        // Seen after those.
        Assert.True(one.Roles.AssignRole("bob", RolePermissions.Viewer));
        Assert.Empty(one.Roles.GetRolesForUser("mallory"));
        Assert.Equal([RolePermissions.Viewer], one.Roles.GetRolesForUser("alice"));
    }

    [Fact]
    public async Task OneInstanceEvaluatesTheRulesAndAnotherTakesOver()
    {
        var one = await StartAsync(turn: true);
        await UntilAsync(() => one.Turn.IsMine);
        var two = await StartAsync(turn: true);
        await UntilAsync(() => one.Turn.IsMine != two.Turn.IsMine);

        var (evaluating, other) = one.Turn.IsMine ? (one, two) : (two, one);
        Assert.True(other.Alerting.SaveRules([new AlertRule { Name = "Down", Type = AlertRuleType.BrokerDown, CooldownMinutes = 5 }]));
        await UntilAsync(() => evaluating.Alerting.HasRules);
        await evaluating.Alerting.EvaluateAsync(new MetricsSnapshot(), [], brokerReachable: false, Ct);
        await UntilAsync(() => other.Alerting.GetEvents().Count == 1);

        await evaluating.StopAsync();
        await UntilAsync(() => other.Turn.IsMine);

        // It knows what the first one has sent.
        await other.Alerting.EvaluateAsync(new MetricsSnapshot(), [], brokerReachable: false, Ct);
        var alert = Assert.Single(other.Alerting.GetEvents());
        Assert.True(other.Alerting.Resolve(alert.Id));
        Assert.Equal(1, other.Alerting.ClearResolvedHistory());
        Assert.Empty(other.Alerting.GetEvents());
    }

    [Fact]
    public async Task WithoutABrokerNothingChangesAndAlertsAreStillSentOnce()
    {
        var one = await StartAsync();
        Assert.True(one.Alerting.SaveRules([new AlertRule { Name = "Down", Type = AlertRuleType.BrokerDown, CooldownMinutes = 5 }]));

        await _broker.DisposeAsync();
        await UntilAsync(() => !one.Roles.AssignRole("alice", RolePermissions.Admin));
        Assert.Empty(one.Roles.GetRolesForUser("alice"));

        await one.Alerting.EvaluateAsync(new MetricsSnapshot(), [], brokerReachable: false, Ct);
        await one.Alerting.EvaluateAsync(new MetricsSnapshot(), [], brokerReachable: false, Ct);
        Assert.Single(one.Alerting.GetEvents());
    }

    [Fact]
    public async Task AnEditorKeepsWhatSomebodyElseHasChangedMeanwhile()
    {
        var one = await StartAsync();
        var two = await StartAsync();
        Assert.True(one.Alerting.SaveRules([new AlertRule { Name = "A" }, new AlertRule { Name = "B" }]));
        await UntilAsync(() => two.Alerting.GetRules().Count == 2);
        var loaded = two.Alerting.GetRules();
        var edited = two.Alerting.GetRules().ToList();

        // One changes A and adds C; two, which has not seen that, changes B.
        var rules = one.Alerting.GetRules().ToList();
        rules.Single(r => r.Name == "A").Name = "A2";
        Assert.True(one.Alerting.SaveRules([.. rules, new AlertRule { Name = "C" }]));
        await UntilAsync(() => two.Alerting.GetRules().Count == 3);
        edited.Single(r => r.Name == "B").Name = "B2";
        Assert.True(two.Alerting.SaveRules(edited, loaded));

        await UntilAsync(() => one.Alerting.GetRules().Any(r => r.Name == "B2"));
        Assert.Equal(["A2", "B2", "C"], one.Alerting.GetRules().Select(r => r.Name).Order(StringComparer.Ordinal));
    }

    [Fact]
    public void AShortKeyIsRefused()
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Surgewave:SharedState:BootstrapServers"] = "localhost:9092",
            ["Surgewave:SharedState:Key"] = "short",
        }).Build();

        var error = Assert.Throws<InvalidOperationException>(() => new ServiceCollection().AddControlState(configuration, _directory));
        Assert.Contains("Surgewave:SharedState:Key", error.Message, StringComparison.Ordinal);
    }

    private async Task<Instance> StartAsync(string? directory = null, bool turn = false)
    {
        directory ??= Path.Combine(_directory, _instances.Count.ToString(System.Globalization.CultureInfo.InvariantCulture));
        var instance = new Instance(new Dictionary<string, string?>
        {
            ["Surgewave:SharedState:BootstrapServers"] = $"127.0.0.1:{_broker.Port}",
            ["Surgewave:SharedState:Key"] = Key,
            ["Surgewave:Roles:StorePath"] = Path.Combine(directory, "roles.json"),
            ["Surgewave:Alerting:StorePath"] = Path.Combine(directory, "alerts.json"),
        }, _directory);
        _instances.Add(instance);
        await instance.StartAsync(turn);
        return instance;
    }

    private static async Task UntilAsync(Func<bool> condition)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        timeout.CancelAfter(TimeSpan.FromSeconds(30));
        while (!condition())
            await Task.Delay(20, timeout.Token);
    }

    // The services of one instance of Control, without its pages.
    private sealed class Instance : IAsyncDisposable
    {
        private readonly ServiceProvider _services;
        private readonly List<IHostedService> _running = [];

        public Instance(Dictionary<string, string?> settings, string contentRoot)
        {
            var services = new ServiceCollection();
            services.AddLogging();
            services.AddHttpClient();
            services.AddControlState(new ConfigurationBuilder().AddInMemoryCollection(settings).Build(), contentRoot);
            services.AddSingleton<AlertNotificationDispatcher>();
            services.AddSingleton<IRoleService, RoleService>();
            services.AddSingleton<IAlertingService, AlertingService>();
            _services = services.BuildServiceProvider();
        }

        public IRoleService Roles => _services.GetRequiredService<IRoleService>();

        public IAlertingService Alerting => _services.GetRequiredService<IAlertingService>();

        public IAlertEvaluationTurn Turn => _services.GetRequiredService<IAlertEvaluationTurn>();

        public async Task StartAsync(bool turn)
        {
            foreach (var service in _services.GetServices<IHostedService>().Where(s => turn || s is not GroupEvaluationTurn))
            {
                await service.StartAsync(Ct);
                _running.Add(service);
            }

            // Until the topic is read.
            var documents = _services.GetRequiredService<TopicDocuments>();
            await UntilAsync(() => documents.IsFollowing);
        }

        public async Task StopAsync()
        {
            foreach (var service in _running)
                await service.StopAsync(CancellationToken.None);
            _running.Clear();
        }

        public async ValueTask DisposeAsync()
        {
            await StopAsync();
            await _services.DisposeAsync();
        }
    }
}
