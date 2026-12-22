# Embedded Broker

Run Surgewave in-process for testing, development, or microservice architectures.

## Overview

`SurgewaveRuntime` runs a Surgewave broker within your application process. It is the same broker the standalone
`surgewave-broker` host runs, started from code instead of configuration files.

## Installation

```bash
dotnet add package Kuestenlogik.Surgewave.Runtime
```

## Basic Usage

```csharp
using Kuestenlogik.Surgewave.Runtime;

// Build the options, start the broker
await using var broker = await SurgewaveRuntime.CreateBuilder()
    .WithPort(9092)
    .WithMemoryStorage()
    .WithAutoCreateTopics()
    .Build()
    .StartAsync();

// The broker now listens on broker.BootstrapServers ("127.0.0.1:9092").
// Use any Kafka client to connect.

// The broker stops when disposed.
```

`Build()` returns a `SurgewaveRuntimeOptions` record; `StartAsync()` on it starts the broker and returns the running
`SurgewaveRuntime`. `SurgewaveRuntime.StartAsync(options)` does the same for options built by hand.

## Configuration Options

```csharp
await using var broker = await SurgewaveRuntime.CreateBuilder()
    // Network
    .WithHost("127.0.0.1")
    .WithPort(0)                    // 0 picks a free port; read it from broker.Port
    .WithBrokerId(1)

    // Storage
    .WithMemoryStorage()            // In-memory (fast, no persistence)
    // .WithFileStorage()           // File-based (persistent)
    // .WithStorageEngine(StorageEngines.ZeroCopyWal) // Zero-copy WAL

    // Topics
    .WithAutoCreateTopics()
    .WithPartitions(3)              // Default partition count for new topics

    // Data directory (for file-based storage); removed on dispose unless WithCleanup(false)
    .WithDataDirectory(Path.Combine(Path.GetTempPath(), "surgewave-test"))
    .WithCleanup(false)

    .Build()
    .StartAsync();
```

Further options: `WithRetentionHours`, `WithRetentionBytes`, `WithSasl`, `WithTls`, `WithAcl`, `WithoutKafka` (native
protocol only), `WithLogging(loggerFactory)` and `WithShutdownTimeout(seconds)`. `ConfigureFrom(brokerConfig)` takes
the settings of an existing `BrokerConfig`.

## Integration Testing

### xUnit Example

```csharp
public class KafkaIntegrationTests : IAsyncLifetime
{
    private SurgewaveRuntime _broker = null!;

    public async ValueTask InitializeAsync()
    {
        _broker = await SurgewaveRuntime.CreateBuilder()
            .WithPort(0)            // a free port, so parallel test classes never collide
            .WithMemoryStorage()
            .Build()
            .StartAsync();
    }

    public ValueTask DisposeAsync() => _broker.DisposeAsync();

    [Fact]
    public async Task ProduceConsume_RoundTrip_Success()
    {
        // Arrange
        var config = new ProducerConfig { BootstrapServers = _broker.BootstrapServers };
        using var producer = new ProducerBuilder<string, string>(config).Build();

        // Act
        await producer.ProduceAsync("test-topic", new Message<string, string>
        {
            Key = "key",
            Value = "value"
        });

        // Assert
        var consumerConfig = new ConsumerConfig
        {
            BootstrapServers = _broker.BootstrapServers,
            GroupId = "test-group",
            AutoOffsetReset = AutoOffsetReset.Earliest
        };
        using var consumer = new ConsumerBuilder<string, string>(consumerConfig).Build();
        consumer.Subscribe("test-topic");

        var result = consumer.Consume(TimeSpan.FromSeconds(5));
        Assert.Equal("value", result.Message.Value);
    }
}
```

### NUnit Example

```csharp
[TestFixture]
public class KafkaTests
{
    private SurgewaveRuntime _broker = null!;

    [OneTimeSetUp]
    public async Task Setup()
    {
        _broker = await SurgewaveRuntime.CreateBuilder().WithPort(0).WithMemoryStorage().Build().StartAsync();
    }

    [OneTimeTearDown]
    public async Task Teardown()
    {
        await _broker.DisposeAsync();
    }

    [Test]
    public async Task TestProduceConsume()
    {
        // Test implementation, connecting to _broker.BootstrapServers
    }
}
```

## Configuration Section

An embedded broker is the broker of the broker application: the same parts, made in the same place. `WithConfiguration`
takes its settings from a section of the host's configuration, by the names the
[configuration reference](../reference/config-reference.md) lists for the section `Surgewave`:

```csharp
await using var broker = await SurgewaveRuntime.CreateBuilder()
    .WithConfiguration(configuration.GetSection("Messaging"))
    .Build()
    .StartAsync();
```

```json
{
  "Messaging": {
    "Port": 9092,
    "DataDirectory": "/var/lib/shop/messaging",
    "Security": {
      "SaslEnabled": true,
      "Users": [ "orders:<password>" ],
      "AclEnabled": true,
      "AllowIfNoAclFound": false,
      "SuperUsers": [ "User:orders" ]
    }
  }
}
```

A setting the section does not name keeps the default of the embedded broker, which is the loopback address, a free port
and a temporary data directory. A call after `WithConfiguration` wins over the section. `ClusterNodes` or
`ControllerQuorumVoters` in the section turn the cluster on.

The gRPC and REST API and plugins are served on request, see [below](#grpc-and-rest-api). The Schema Registry, GraphQL and
Connect belong to the broker application; their settings have no effect here. A storage engine nobody brought stops the
start: `file`, `memory`, `zerocopy-wal` and `zerocopy-memory` are there, others come with a plugin.

## gRPC and REST API

`WithHttpApi`, from the package `Kuestenlogik.Surgewave.Hosting`, serves the gRPC and REST API of the broker application
beside the client port. Without it an embedded broker opens no HTTP port.

```csharp
using Kuestenlogik.Surgewave.Hosting;

await using var broker = await SurgewaveRuntime.CreateBuilder()
    .WithMemoryStorage()
    .WithHttpApi(api =>
    {
        api.Port = 9093;        // REST, /health, /health/live, /health/ready
        api.GrpcPort = 9094;    // gRPC
    })
    .Build()
    .StartAsync();

using var channel = GrpcChannel.ForAddress(broker.GrpcAddress!);
var topics = await httpClient.GetStringAsync(new Uri(broker.RestAddress!, "/v3/topics"));
```

- **Ports.** A port left out is a free one; `RestAddress` and `GrpcAddress` say where the API is. It is bound to the
  address of the broker, so to loopback unless `WithHost` says otherwise.
- **TLS.** gRPC needs HTTP/2, which an endpoint without TLS serves only alone, hence two ports. With
  `api.Certificate` one port, `api.Port`, serves both over TLS.
- **From the section.** What the call leaves out comes from the broker's section: `GrpcPort`, `GrpcUseTls` with
  `GrpcCertificatePath`, `GrpcCertificateKeyPath` and `GrpcCertificatePassword`, and `PluginsDirectory`. A `Kestrel`
  section is the host's own and is not read.
- **Access.** `Security:RestApiAuth` of the section asks for tokens as in the
  [broker application](../reference/rest-api-reference.md). Without it every caller that reaches the port may manage the
  broker.
- **A cluster of one.** The API needs a controller. The broker becomes a cluster of one unless it is part of a larger one,
  and with that also binds a replication port, on loopback where the client port is.
- **Several brokers.** Each has an API of its own; nothing is shared between the brokers of a process.

### Plugins

`api.PluginsDirectory` names a directory of installed plugins, laid out as the `plugins` directory of the broker
application: one directory with a `plugin.json` for each. Protocols, storage engines and broker plugins found there are
activated when their settings enable them, and map their endpoints on the REST port.

```csharp
.WithConfiguration(configuration.GetSection("Messaging"))    // "WebSocket": { "Enabled": true }
.WithHttpApi(api => api.PluginsDirectory = "/opt/shop/plugins")
```

A plugin reads its settings under `Surgewave`, whatever the host calls its section. Only plugins of this directory are
activated, not those the process happens to have loaded. The Kafka plugin is passed over, since the embedded broker brings
Kafka itself. A directory that does not exist stops the start. A plugin is code that runs in the process: whoever can
write to the directory can run code there.

## Generic Host and ASP.NET Core

`Kuestenlogik.Surgewave.Hosting` starts the broker with the host and stops it with the host:

```bash
dotnet add package Kuestenlogik.Surgewave.Hosting
```

```csharp
var builder = WebApplication.CreateBuilder(args);

builder.AddSurgewaveBroker("Messaging");                     // the section shown above
builder.Services.AddHealthChecks().AddSurgewaveBroker();     // tagged "ready"

var app = builder.Build();
app.MapHealthChecks("/health/ready", new() { Predicate = check => check.Tags.Contains("ready") });
app.Run();
```

What a section cannot say goes into the second argument:
`builder.AddSurgewaveBroker("Messaging", broker => broker.WithMemoryStorage())`.

- **Readiness.** The check is healthy while the broker answers clients. A broker of a cluster is unhealthy until it has
  caught up with the metadata log, for which a majority of the voters has to run, and while it is fenced or cut off from
  the controller. The host's start does not wait for the other brokers.
- **The running broker.** `SurgewaveRuntime` is in the services once the host has started: `BootstrapServers`, `Port`,
  `LogManager`, `ClusterState`, and with `WithHttpApi` also `RestAddress` and `GrpcAddress`.
- **Logging.** The broker logs to the host's `ILoggerFactory`.
- **Metrics.** The broker measures with the meter `Kuestenlogik.Surgewave.Broker`; add it to the host's OpenTelemetry
  with `metrics.AddMeter(BrokerMetrics.MeterName)`.

`builder.AddSurgewave()` remains for a broker of a few settings, from the section `Surgewave`.

## IPv4-Only Mode

In environments without IPv6 support (some Docker/CI setups), use IPv4-only mode to avoid connection issues:

```csharp
await using var runtime = await SurgewaveRuntime.CreateBuilder()
    .WithPort(0)               // Dynamic port
    .WithIPv4Only()            // Bind to 127.0.0.1 only
    .WithMemoryStorage()
    .WithAutoCreateTopics()
    .Build()
    .StartAsync();

// Connect using the IPv4 address explicitly
var bootstrapServers = $"127.0.0.1:{runtime.Port}";
```

When IPv4-only mode is enabled, the broker advertises `127.0.0.1` in metadata responses, ensuring clients don't attempt IPv6 connections.

## Clusters

Several runtimes in one process form a cluster: give each a broker id, a replication port, the other nodes and the
controller quorum.

```csharp
// ports[0..2]: client ports, ports[3..5]: replication ports, reserved up front
var quorum = "1@127.0.0.1:19192,2@127.0.0.1:19193,3@127.0.0.1:19194";
var nodes = new[] { "1:127.0.0.1:19092:19192", "2:127.0.0.1:19093:19193", "3:127.0.0.1:19094:19194" };

var brokers = new List<SurgewaveRuntime>();
for (var i = 0; i < 3; i++)
{
    brokers.Add(await SurgewaveRuntime.CreateBuilder()
        .WithBrokerId(i + 1)
        .WithPort(19092 + i)
        .WithReplicationPort(19192 + i)
        .WithCluster(nodes.Where((_, n) => n != i))
        .WithControllerQuorum(quorum)
        .WithMemoryStorage()
        .Build()
        .StartAsync());
}
```

To try a cluster by hand, `scripts/stack.ps1 start -Brokers 3` starts three broker processes instead.

## Limitations

- **No Persistence** (Memory mode) - Data lost on restart
- **Resource Sharing** - Competes with application for CPU/memory

## Best Practices

1. **Use Memory Storage for Tests** - Faster and no cleanup needed
2. **Use Port 0 in Tests** - The broker picks a free port; connect via `BootstrapServers`
3. **Dispose Properly** - Always dispose to release resources
4. **Isolate Tests** - Use unique topic names per test

## Next Steps

- [Storage Backends](../storage/index.md) - Storage configuration
- [Client APIs](../clients/index.md) - Connecting to the broker
- [Performance Tuning](../performance/tuning.md) - Optimization options
