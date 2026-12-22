using Kuestenlogik.Surgewave.Runtime;
using Kuestenlogik.Surgewave.Testing;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Kuestenlogik.Surgewave.IntegrationTests.Fixtures;

/// <summary>
/// An embedded broker with SASL, shared by the tests of its collection: the user is in a configuration section, as the
/// broker application has it (#206).
/// </summary>
public sealed class SaslBrokerFixture : IAsyncLifetime
{
    public const string TestUsername = "testuser";
    public const string TestPassword = "testpassword";

    // Static instance for test compatibility (collection fixture is singleton per collection)
    private static SaslBrokerFixture? _instance;

    private readonly ILoggerFactory _loggerFactory = TestLogging.CreateConsoleFactory();
    private SurgewaveRuntime? _runtime;

    /// <summary>The address of the broker, on a port of its own.</summary>
    public static string BootstrapServers =>
        _instance?._runtime?.BootstrapServers ?? throw new InvalidOperationException("SASL Broker not started");

    public int Port => _runtime?.Port ?? 0;

    public async ValueTask InitializeAsync()
    {
        var configuration = new ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
        {
            ["Surgewave:DefaultNumPartitions"] = "3",
            ["Surgewave:Security:SaslEnabled"] = "true",
            ["Surgewave:Security:SaslMechanisms:0"] = "PLAIN",
            ["Surgewave:Security:Users:0"] = $"{TestUsername}:{TestPassword}",
        }).Build();

        _runtime = await SurgewaveRuntime.CreateBuilder()
            .WithConfiguration(configuration.GetSection("Surgewave"))
            .WithLogging(_loggerFactory)
            .Build()
            .StartAsync();
        _instance = this;
    }

    public async ValueTask DisposeAsync()
    {
        if (_instance == this)
            _instance = null;
        if (_runtime is not null)
            await _runtime.DisposeAsync();
        _loggerFactory.Dispose();
    }
}

/// <summary>
/// Collection definition for sharing the SASL broker fixture across multiple test classes.
/// </summary>
[CollectionDefinition("SaslBroker")]
public class SaslBrokerCollection : ICollectionFixture<SaslBrokerFixture>
{
}
