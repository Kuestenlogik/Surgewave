# .NET Client

The Surgewave native .NET client provides high-performance messaging.

## Installation

```bash
dotnet add package Kuestenlogik.Surgewave.Client
```

## Quick Start

```csharp
using Kuestenlogik.Surgewave.Client;
using Kuestenlogik.Surgewave.Client.Native;

// Create native client
await using var client = new SurgewaveNativeClient("localhost", 9092);
await client.ConnectAsync();

// Produce
await client.Messaging.Send("my-topic")
    .WithValue("Hello, Surgewave!")
    .ExecuteAsync();

// Or use the fluent builder
await using var surgewaveClient = await SurgewaveClient.Create("localhost:9092")
    .WithClientId("my-app")
    .BuildAsync();
```

## Typed Producer/Consumer

```csharp
// Typed producer
await using var producer = new SurgewaveProducer<string, Order>(options =>
{
    options.BootstrapServers = "localhost:9092";
    options.KeySerializer = Serializers.String;
    options.ValueSerializer = Serializers.Json<Order>();
});

await producer.ProduceAsync("orders", "order-123", new Order { Id = 123 });

// Typed consumer
await using var consumer = new SurgewaveConsumer<string, Order>(options =>
{
    options.BootstrapServers = "localhost:9092";
    options.GroupId = "order-processor";
    options.ValueDeserializer = Serializers.JsonDeserializer<Order>();
});

consumer.Subscribe("orders");
while (true)
{
    var record = await consumer.ConsumeAsync();
    if (record != null)
        Console.WriteLine($"Order: {record.Value.Id}");
}
```

## Serializers

Built-in serializers:

| Serializer | Type | Description |
|------------|------|-------------|
| `Serializers.String` | string | UTF-8 encoding |
| `Serializers.ByteArray` | byte[] | Pass-through |
| `Serializers.Int32` | int | Big-endian |
| `Serializers.Int64` | long | Big-endian |
| `Serializers.Guid` | Guid | 16-byte binary |
| `Serializers.Json<T>()` | T | System.Text.Json |
| `Serializers.JsonDeserializer<T>()` | T | System.Text.Json (deserializer) |

## Fluent API

```csharp
await client.Messaging.Send("orders")
    .ToPartition(Partitioner.ByKey)
    .WithKey("order-123")
    .WithValue(orderData)
    .WithHeader("correlation-id", correlationId)
    .WithHeader("source", "order-service")
    .UsePreset(SendPreset.LowLatency)
    .ExecuteAsync();
```

## Partitioner Strategies

```csharp
// Round-robin (default)
.ToPartition(Partitioner.RoundRobin)

// By key hash
.ToPartition(Partitioner.ByKey)

// Sticky (same partition until batch)
.ToPartition(Partitioner.Sticky)

// Random
.ToPartition(Partitioner.Random)

// Custom
.ToPartition(new CustomPartitioner())
```

## Send Presets

| Preset | Description |
|--------|-------------|
| `LowLatency` | Immediate send, no batching |
| `Balanced` | Moderate batching (default) |
| `HighThroughput` | Large batches, high linger |
| `Reliable` | Five retries with growing pauses, compressed |

## Client Construction

Use the fluent builder or create instances directly:

```csharp
// Fluent builder (auto-detects protocol)
await using var client = await SurgewaveClient.Create("localhost:9092")
    .WithClientId("my-app")
    .UseSurgewaveProtocol()           // or .UseKafkaProtocol()
    .WithTransport(SurgewaveTransportType.Auto)
    .BuildAsync();

// Direct native client construction
await using var native = new SurgewaveNativeClient("localhost", 9092);
await native.ConnectAsync();
```

## Clients of a Cluster

A native client is given one broker, or several to try in turn, and connects to one of them. It
reaches the partitions and the consumer groups of the other brokers through it: when a broker
refuses a request because another one leads the partition or coordinates the group, the client asks
who that is, connects there and sends the request again. The next request for the same partition or
group goes there at once. The other brokers are reached at the addresses they advertise
([Listeners](../setup/configuration.md)).

This covers producing, fetching, offsets, nacks and the operations of consumer groups. Not covered:

- A partition without a leader, during an election: the request fails with `NotLeader`, as before,
  and the caller sends it again.
- A request that a lost connection left without an answer fails. It is not sent a second time,
  because the broker may have carried it out.
- Transactions stay with the broker that began them, and a streaming subscription with the broker
  the client is connected to: use the leader of the partition for both.

## Acknowledgements

A send is answered once the partition's leader has the record. If that broker fails before a replica
has fetched it, the record is lost. With `RequiredAcks = -1` the answer comes once every in-sync
replica has it:

```csharp
await using var native = new SurgewaveNativeClient("localhost", 9092) { RequiredAcks = -1 };

await using var producer = client.CreateProducer<string, string>(options => options.RequiredAcks = -1);
```

How many replicas that are at least is the topic's `min.insync.replicas`. With fewer in sync the
send fails with `NotEnoughReplicas` and nothing is appended; if they do not confirm within 30
seconds it fails with `NotEnoughReplicasAfterAppend`. A broker that does not know the option yet
answers as without it.

## Error Handling

```csharp
try
{
    await client.Messaging.Send("topic").WithValue(data).ExecuteAsync();
}
catch (ProtocolException ex)
{
    // Protocol-level error from broker
    Console.WriteLine($"Error: {ex.ErrorCode}");
}
catch (BrokerConnectionException ex)
{
    // Connection failed
    Console.WriteLine($"Connection lost: {ex.Message}");
}
```

## Reactive Extensions

```csharp
// IObservable support
var observable = client.Messaging.AsObservable("events");
observable
    .Where(m => m.Key.StartsWith("important"))
    .Subscribe(m => Process(m));
```

## Admin Operations

Admin operations are available on the `SurgewaveNativeClient`:

```csharp
// Topic management
await client.Topics.CreateAsync("new-topic", partitions: 3);
var topics = await client.Topics.ListAsync();

// Cluster info
var cluster = await client.Cluster.GetClusterInfoAsync();

// Quota management
var quotas = await client.Admin.GetQuotaConfigAsync();
```

## Dependency injection

`Kuestenlogik.Surgewave.Client.Hosting` registers producers and consumers in an application with a service collection. It brings the
client and no broker:

```bash
dotnet add package Kuestenlogik.Surgewave.Client.Hosting
```

```csharp
using Kuestenlogik.Surgewave.Hosting;

builder.Services.AddSurgewaveProducer<string, string>(options => options.BootstrapServers = "localhost:9092");
builder.Services.AddSurgewaveConsumer<string, string>(options =>
{
    options.BootstrapServers = "localhost:9092";
    options.GroupId = "order-processor";
});
```

`SurgewaveProducer<string, string>` and `SurgewaveConsumer<string, string>` can be injected then. `AddSurgewaveProducerFactory` registers an
`ISurgewaveProducerFactory` for an application that makes its producers itself. For a broker in the same process, the package
`Kuestenlogik.Surgewave.Hosting` has `AddSurgewaveProducerForEmbeddedBroker` and `AddSurgewaveConsumerForEmbeddedBroker`.

## Timestamps and headers of single messages

A message has the time at which the broker took it, unless it brings its own:

```csharp
await client.Messaging.Send("orders").WithKey("order-123").WithValue("created").WithHeader("trace", "abc")
    .At(orderedAt).ExecuteAsync();

await client.Messaging.SendMessagesAsync("orders", partition: 0,
[
    new Message(key, first) { Timestamp = 1_700_000_000_000 },
    new Message(key, second),
]);
```

The topic decides what it takes: `message.timestamp.before.max.ms` and `message.timestamp.after.max.ms` refuse the messages with
`InvalidRecord`, and with `message.timestamp.type=LogAppendTime` the broker's time replaces what the message brings.

## Using a client in a library

A library that sends or reads and is itself used by an application references the contracts alone:

```bash
dotnet add package Kuestenlogik.Surgewave.Client.Abstractions
```

The package has `ISurgewaveClient`, `IProducer`, `IConsumer`, their options and results, the serializer interfaces, the exceptions
and `SurgewaveClientBuilder`, all in the namespaces they have in the client:

```csharp
using Kuestenlogik.Surgewave.Client;

await using var client = await new SurgewaveClientBuilder("localhost:9092").BuildAsync();
await using var producer = client.CreateProducer<string, string>();
await producer.ProduceAsync("orders", "order-123", "created");
```

The application references `Kuestenlogik.Surgewave.Client`, in the version it wants, and the builder finds the client there. Without that
package `BuildAsync` throws an `InvalidOperationException` that names it. An application that has a client of its own, for
example one for tests, sets `SurgewaveClientBuilder.Provider`.

`Kuestenlogik.Surgewave.Schema.Registry.Client` needs the contracts alone as well, so a library may use `SchemaRegistryClient` too.

`NativeClient` of an `ISurgewaveClient` belongs to the package `Kuestenlogik.Surgewave.Client`. It takes `using Kuestenlogik.Surgewave.Client.Native;`.

## Debugging with Source Link

All Surgewave NuGet packages include Source Link support and publish debug symbols (`.snupkg`) to the NuGet symbol server. This allows you to step into Surgewave source code while debugging.

### Setup (one-time)

In Visual Studio: **Debug > Options > Symbols** and add:
```
https://symbols.nuget.org/download/symbols
```

Also enable: **Debug > Options > General > Enable Source Link support**

In Rider: **Settings > Build > Debugger > Symbol Servers** and add the same URL.

### Verifying

Each assembly embeds the Git commit SHA in its `ProductVersion`:
```csharp
var version = typeof(SurgewaveClient).Assembly
    .GetCustomAttribute<AssemblyInformationalVersionAttribute>()?
    .InformationalVersion;
// → "0.1.0+9a18fbcb8e4c00295e5d2c37d9d3a8848f046afb"
```

## Next Steps

- [Producer API](producer.md) - Detailed producer guide
- [Consumer API](consumer.md) - Consumer patterns
- [Admin Operations](admin.md) - Administrative APIs
