using System.Net;
using System.Net.WebSockets;
using System.Text;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Hosting;
using Kuestenlogik.Surgewave.Plugins;
using Kuestenlogik.Surgewave.Storage.Engine.Memory;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace Kuestenlogik.Surgewave.Runtime.Tests;

/// <summary>Plugins on a broker in the process of its host, from the directory the host names (#206).</summary>
[Trait("Category", TestCategories.Integration)]
public sealed class EmbeddedPluginTests : IDisposable
{
    private static readonly HttpClient Http = new();

    private readonly DirectoryInfo _directory = Directory.CreateTempSubdirectory("surgewave-embedded-plugins-");

    public void Dispose() => _directory.Delete(recursive: true);

    [Fact(Timeout = 120_000)]
    public async Task ABrokerPlugin_ServesItsEndpoint_WithTheSettingsItBrings_AndIsDisposedWithTheBroker()
    {
        var ct = TestContext.Current.CancellationToken;
        Install("acme.greeting", typeof(GreetingPlugin).Assembly.Location, settings: """{ "Surgewave": { "Greeting": { "Text": "hello" } } }""");
        await using (var broker = await Start(ct, ("Greeting:Enabled", "true")))
        {
            Assert.Equal("hello from 5", await Http.GetStringAsync(new Uri(broker.RestAddress!, "/greeting"), ct));
        }

        Assert.True(GreetingPlugin.Last!.Disposed);
    }

    [Fact(Timeout = 120_000)]
    public async Task WithoutADirectory_WhatTheProcessHasLoadedIsNotActivated()
    {
        var ct = TestContext.Current.CancellationToken;
        await using var broker = await SurgewaveRuntime.CreateBuilder().WithConfiguration(Section(("Greeting:Enabled", "true")))
            .WithMemoryStorage().WithHttpApi().Build().StartAsync(ct);

        using var answer = await Http.GetAsync(new Uri(broker.RestAddress!, "/greeting"), ct);
        Assert.Equal(HttpStatusCode.NotFound, answer.StatusCode);
    }

    [Fact(Timeout = 120_000)]
    public async Task AStorageEngineOfAPlugin_IsUsed()
    {
        var ct = TestContext.Current.CancellationToken;
        Install("acme.engine", typeof(CountingEngine).Assembly.Location);

        await using var broker = await Start(ct, ("StorageEngine", CountingEngine.Name));

        Assert.Equal(1, CountingEngine.Factories);
    }

    [Fact(Timeout = 60_000)]
    public async Task AStorageEngineNobodyHas_StopsTheStart()
    {
        var ct = TestContext.Current.CancellationToken;

        var failure = await Assert.ThrowsAsync<InvalidOperationException>(
            () => SurgewaveRuntime.CreateBuilder().WithStorageEngine("no-such-engine").Build().StartAsync(ct));

        Assert.Contains("no-such-engine", failure.Message, StringComparison.Ordinal);
    }

    [Fact(Timeout = 60_000)]
    public async Task ADirectoryThatIsNotThere_StopsTheStart()
    {
        var missing = Path.Combine(_directory.FullName, "missing");

        await Assert.ThrowsAsync<DirectoryNotFoundException>(() => SurgewaveRuntime.CreateBuilder().WithMemoryStorage()
            .WithHttpApi(api => api.PluginsDirectory = missing).Build().StartAsync(TestContext.Current.CancellationToken));
    }

    /// <summary>A plugin as it is shipped: its assembly, which nothing here refers to, and its manifest.</summary>
    [Fact(Timeout = 120_000)]
    public async Task TheWebSocketPlugin_TakesWhatABrowserSends()
    {
        var ct = TestContext.Current.CancellationToken;
        Install("kuestenlogik.surgewave.protocol.websocket",
            Path.Combine(AppContext.BaseDirectory, "plugin-under-test", "Kuestenlogik.Surgewave.Protocol.WebSocket.dll"));
        await using var broker = await Start(ct, ("WebSocket:Enabled", "true"));
        using var socket = new ClientWebSocket();

        await socket.ConnectAsync(new UriBuilder(broker.RestAddress!) { Scheme = "ws", Path = "/ws/produce/from-the-browser" }.Uri, ct);
        await socket.SendAsync(Encoding.UTF8.GetBytes("""{"value":"hi"}"""), WebSocketMessageType.Text, endOfMessage: true, ct);
        // Answered once what was sent before it is written.
        await socket.CloseAsync(WebSocketCloseStatus.NormalClosure, statusDescription: null, ct);

        Assert.Equal(1, broker.LogManager.GetLog(new() { Topic = "from-the-browser", Partition = 0 })?.HighWatermark);
    }

    private Task<SurgewaveRuntime> Start(CancellationToken ct, params (string Key, string Value)[] settings) =>
        SurgewaveRuntime.CreateBuilder().WithConfiguration(Section([("BrokerId", "5"), ("StorageEngine", "memory"), .. settings]))
            .WithHttpApi(api => api.PluginsDirectory = _directory.FullName).Build().StartAsync(ct);

    private static IConfiguration Section(params (string Key, string Value)[] settings) =>
        new ConfigurationBuilder().AddInMemoryCollection(
            settings.GroupBy(s => s.Key).ToDictionary(s => s.Key, s => (string?)s.Last().Value)).Build();

    private void Install(string id, string assembly, string? settings = null)
    {
        var directory = _directory.CreateSubdirectory(id).FullName;
        var file = Path.GetFileName(assembly);
        File.Copy(assembly, Path.Combine(directory, file));
        File.WriteAllText(Path.Combine(directory, "plugin.json"),
            $$"""{ "id": "{{id}}", "name": "{{id}}", "version": "1.0.0", "assemblies": [ "{{file}}" ], "pluginSettings": "pluginsettings.json" }""");
        if (settings is not null)
            File.WriteAllText(Path.Combine(directory, "pluginsettings.json"), settings);
    }
}

/// <summary>A broker plugin that answers with a setting and the id of the broker it is in.</summary>
public sealed class GreetingPlugin : IBrokerPlugin, IAsyncDisposable
{
    public static GreetingPlugin? Last { get; private set; }

    public bool Disposed { get; private set; }

    public string FeatureId => "Acme.Greeting";

    public string DisplayName => "Greeting";

    public bool IsConfigEnabled(IConfiguration configuration) => configuration.GetValue<bool>("Surgewave:Greeting:Enabled");

    public void ConfigureServices(IServiceCollection services, IConfiguration configuration) => Last = this;

    public void Configure(object host, IServiceProvider services)
    {
        var text = services.GetRequiredService<IConfiguration>()["Surgewave:Greeting:Text"];
        var broker = services.GetRequiredService<Broker.BrokerConfig>().BrokerId;
        ((WebApplication)host).MapGet("/greeting", () => Results.Text($"{text} from {broker}"));
    }

    public ValueTask DisposeAsync()
    {
        Disposed = true;
        return ValueTask.CompletedTask;
    }
}

/// <summary>A storage engine under a name of its own.</summary>
public sealed class CountingEngine : IStorageEnginePlugin
{
    public const string Name = "acme-counting";

    private static int _factories;

    public static int Factories => _factories;

    public string FeatureId => "Acme.Engine";

    public string DisplayName => "Counting engine";

    public string StorageEngineName => Name;

    public IReadOnlyList<string> SupportedModes { get; } = [Name];

    public ILogSegmentFactory CreateFactory(string storageEngine, IConfiguration configuration)
    {
        Interlocked.Increment(ref _factories);
        return new MemoryLogSegmentFactory();
    }
}
