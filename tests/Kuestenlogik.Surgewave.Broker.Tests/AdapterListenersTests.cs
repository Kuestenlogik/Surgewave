using System.Net;
using System.Net.NetworkInformation;
using Kuestenlogik.Surgewave.Core.Configuration;
using Kuestenlogik.Surgewave.Core.Storage;
using Kuestenlogik.Surgewave.Protocol.Amqp;
using Kuestenlogik.Surgewave.Protocol.Mqtt;
using Kuestenlogik.Surgewave.Protocol.PostgreSql;
using Kuestenlogik.Surgewave.Protocol.Quic;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests;

/// <summary>
/// The listener of each protocol adapter binds the address the configuration names (#293) — its own, or the one of
/// the client listener. They were on every interface, whatever the broker was told. The operating system is asked.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class AdapterListenersTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(30);

    [Theory]
    [InlineData("Surgewave:BindAddress", "127.0.0.1")]
    [InlineData("Surgewave:Host", "127.0.0.1")]
    public async Task AnAdapterWithoutAnAddressOfItsOwnFollowsTheClientListener(string setting, string address)
    {
        await using var adapters = await Adapters.StartAsync((setting, address));

        Assert.All(adapters.Ports, port => Assert.Equal([address], BoundTo(port.Value)));
        Assert.Equal(address, adapters.QuicBindAddress);
    }

    [Fact]
    public async Task TheAddressOfAnAdapterGoesBeforeTheOneOfTheClientListener()
    {
        await using var adapters = await Adapters.StartAsync(
        [
            ("Surgewave:BindAddress", "127.0.0.1"),
            .. new[] { "Amqp", "Mqtt", "PostgreSql", "Quic" }.Select(a => ($"Surgewave:{a}:BindAddress", "127.0.0.2")),
        ]);

        Assert.All(adapters.Ports, port => Assert.Equal(["127.0.0.2"], BoundTo(port.Value)));
        Assert.Equal("127.0.0.2", adapters.QuicBindAddress);
    }

    [Fact]
    public void AnAddressThatIsNoneIsAnError()
    {
        const string name = "broker.example";
        Assert.All(
            new IValidatableConfig[]
            {
                new AmqpConfig { BindAddress = name }, new MqttConfig { BindAddress = name },
                new PostgreSqlConfig { BindAddress = name }, new QuicConfig { BindAddress = name },
            },
            config => Assert.Contains(config.Validate(), error => error.Contains(name, StringComparison.Ordinal)));
    }

    private static string[] BoundTo(int port) =>
        [.. IPGlobalProperties.GetIPGlobalProperties().GetActiveTcpListeners().Where(e => e.Port == port).Select(e => e.Address.ToString())];

    private sealed class Adapters(ServiceProvider services, Dictionary<string, int> ports) : IAsyncDisposable
    {
        public Dictionary<string, int> Ports => ports;

        public string? QuicBindAddress => services.GetRequiredService<IOptions<QuicConfig>>().Value.BindAddress;

        public static async Task<Adapters> StartAsync(params (string Key, string Value)[] settings)
        {
            var reserved = TestPorts.Reserve(3);
            var ports = new Dictionary<string, int> { ["Amqp"] = reserved[0], ["Mqtt"] = reserved[1], ["PostgreSql"] = reserved[2] };
            var configuration = new ConfigurationBuilder().AddInMemoryCollection(
            [
                .. ports.SelectMany(p => new KeyValuePair<string, string?>[]
                {
                    new($"Surgewave:{p.Key}:Enabled", "true"),
                    new($"Surgewave:{p.Key}:Port", $"{p.Value}"),
                }),
                .. settings.Select(s => new KeyValuePair<string, string?>(s.Key, s.Value)),
            ]).Build();

            var services = new ServiceCollection()
                .AddLogging()
                .AddSingleton(_ => TestLogManager.CreateInMemory())
                .AddSingleton<IPayloadProducer>(sp => new PayloadProducer(
                    sp.GetRequiredService<LogManager>(), new PayloadProducerOptions { AutoCreateTopics = true }))
                .AddSurgewaveAmqp(configuration)
                .AddSurgewaveMqtt(configuration)
                .AddSurgewavePostgreSql(configuration)
                .AddSurgewaveQuic(configuration)
                .BuildServiceProvider();

            var ct = TestContext.Current.CancellationToken;
            foreach (var adapter in services.GetServices<IHostedService>())
                await adapter.StartAsync(ct);
            foreach (var port in ports)
                Assert.True(await ClientDrive.UntilAsync(() => Task.FromResult(BoundTo(port.Value).Length > 0), Bound, ct), $"{port.Key} does not listen");
            return new Adapters(services, ports);
        }

        public async ValueTask DisposeAsync()
        {
            foreach (var adapter in services.GetServices<IHostedService>())
                await adapter.StopAsync(CancellationToken.None);
            await services.DisposeAsync();
        }
    }
}
