# Schema Registry

Surgewave includes a Confluent-compatible Schema Registry.

## Overview

Schema Registry manages schemas for:
- **Avro** - Apache Avro schemas
- **JSON Schema** - JSON-based schemas
- **Protobuf** - Protocol Buffers
- **FlatBuffers** - Memory-efficient serialization

## Configuration

```json
{
  "Surgewave": {
    "SchemaRegistry": {
      "Enabled": true,
      "DataPath": "./data/schemas",
      "DefaultCompatibility": "Backward"
    }
  }
}
```

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `Enabled` | bool | false | Enable Schema Registry |
| `DataPath` | string | ./data/schemas | Path to store schema data |
| `DefaultCompatibility` | string | Backward | Default compatibility for new subjects |

## CLI Usage

### List Subjects

```bash
surgewave schema list
surgewave schema list --include-deleted
```

### Register Schema

```bash
# Avro from string
surgewave schema register user-value --schema '{
  "type": "record",
  "name": "User",
  "fields": [
    {"name": "id", "type": "int"},
    {"name": "name", "type": "string"},
    {"name": "email", "type": "string"}
  ]
}'

# From file
surgewave schema register user-value --file user.avsc --type AVRO
surgewave schema register events-value --file events.proto --type PROTOBUF
```

### Describe Subject

```bash
surgewave schema describe user-value
```

### Get Schema

```bash
surgewave schema get --id 1
surgewave schema get --subject user-value --version latest
surgewave schema get --subject user-value --version 2
```

### Compatibility

```bash
# Check before registering
surgewave schema compatibility check user-value --file new-user.avsc

# Get current level
surgewave schema compatibility get --subject user-value

# Set compatibility
surgewave schema compatibility set BACKWARD --subject user-value
```

### Delete

```bash
surgewave schema delete-subject user-value
surgewave schema delete-version user-value 1
```

## Compatibility Levels

| Level | Description |
|-------|-------------|
| NONE | No compatibility checking |
| BACKWARD | New can read old |
| FORWARD | Old can read new |
| FULL | Both backward and forward |
| BACKWARD_TRANSITIVE | Backward with all versions |
| FORWARD_TRANSITIVE | Forward with all versions |
| FULL_TRANSITIVE | Full with all versions |

## Vector Type

Embeddings are a first-class schema primitive: a vector declares its dimension count and
element dtype in the schema, and the registry enforces both across versions. A vector field's
`dim` and `dtype` must never change, and the vector annotation itself must not appear on or
disappear from an existing field — any of these is rejected as incompatible in **every**
compatibility mode except `NONE`, because a dimension change passes classic type checks (it is
still an array of float) and then silently corrupts every consumer that indexes or allocates
against the declared dimension.

Per format:

```jsonc
// Avro — logicalType on an array of float (f32) or double (f64); dim required
{"name": "embedding", "type": {"type": "array", "items": "float", "logicalType": "vector", "dim": 768}}
```

```jsonc
// JSON Schema — format "vector" with x-vector-dim (required) and x-vector-dtype (default f32)
{"type": "array", "items": {"type": "number"}, "format": "vector", "x-vector-dim": 768, "x-vector-dtype": "f32"}
```

```protobuf
// Protobuf — field option on a repeated float/double field; dtype follows the scalar type
repeated float embedding = 2 [(surgewave.vector).dim = 768];
```

Producers using the Avro or JSON serdes declare the vector once on the .NET type; the
generated schema carries the annotation automatically:

```csharp
using Kuestenlogik.Surgewave.Schema.Registry.Client;

public sealed class DocumentChunk
{
    public string Text { get; set; } = "";

    [SurgewaveVector(768)]
    public float[] Embedding { get; set; } = [];
}
```

A malformed vector declaration (missing or non-positive `dim`, unknown dtype, wrong underlying
type) is rejected at registration with error code 42201; a dim/dtype change on an existing
field is rejected with 409 and a message naming the field and both values.

## Impact Analysis

An incompatible schema change does not abstractly "fail the check" — it breaks the named
readers of the topic, and everything downstream of a broken pipeline goes stale. When the
registry runs inside the broker, it knows those names: consumer groups from committed offsets,
Streams applications from their submitted topologies, and Connect pipelines with their sink
topics. A rejected registration (409) lists them:

```
Field 'id' types are incompatible | Affected pipelines: billing (consumer-group),
enrich (pipeline) | Downstream topics going stale: enriched-orders |
Re-run with ?force=true to register anyway.
```

For CI and pre-deploy checks, the same analysis is available without registering anything:

```bash
curl -X POST http://localhost:9093/subjects/orders-value/impact \
  -H "Content-Type: application/json" \
  -d '{"schema": "...", "schemaType": "AVRO"}'
# → { "compatible": false, "affectedPipelines": [...], "downstreamTopics": [...] }
```

The response always carries the verdict in `compatible`; fail the pipeline on `false`. For
emergencies, `POST /subjects/{subject}/versions?force=true` registers despite an
incompatibility — the compatibility check is skipped, the impact is written to the broker log
as a warning, and the schema format itself is still validated. In the standalone Schema
Registry no lineage source exists; the verdict works the same and `lineageUnavailable: true`
marks that the empty pipeline lists mean "nobody could answer", not "nobody reads this".

## REST API

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/subjects` | GET | List all subjects |
| `/subjects/{subject}/versions` | GET | List versions |
| `/subjects/{subject}/versions` | POST | Register schema |
| `/subjects/{subject}/versions/{version}` | GET | Get schema |
| `/schemas/ids/{id}` | GET | Get by ID |
| `/config` | GET/PUT | Global config |
| `/config/{subject}` | GET/PUT | Subject config |
| `/compatibility/subjects/{subject}/versions/{version}` | POST | Check compatibility |

## Client Usage

Serializers and deserializers take the registry as a client of its REST API, Surgewave's own or any that speaks
Confluent's:

```csharp
using Kuestenlogik.Surgewave.Schema.Registry.Client;

using var registry = new SchemaRegistryClient(new Uri("http://localhost:8081"));
```

`new SchemaRegistryClient(httpClient)` takes an `HttpClient` of yours, with its credentials and headers.

A client that is connected over the native protocol reaches the same registry with `client.Schema`, on the broker's
port. That works where the broker runs the registry itself. With `Surgewave:SchemaRegistry:Enabled=false` or with an
`ExternalUrl` the answer is `SchemaRegistryDisabled`. With `Surgewave:Security:RestApiAuth:Enabled=true` it is
`AuthorizationFailed`: the registry then takes a bearer token, which the native protocol does not carry.

### .NET Producer

```csharp
using Kuestenlogik.Surgewave.Client;
using Kuestenlogik.Surgewave.Schema.Registry.Serdes.Avro;

await using var producer = new SurgewaveProducer<string, User>(options =>
{
    options.BootstrapServers = "localhost:9092";
    options.AsyncValueSerializer = new SchemaRegistryAvroSerializer<User>(
        new AvroSerializerConfig(registry));
});

await producer.ProduceAsync("users", "user-1", new User { Id = 1, Name = "Alice" });
```

### .NET Consumer

```csharp
await using var consumer = new SurgewaveConsumer<string, User>(options =>
{
    options.BootstrapServers = "localhost:9092";
    options.GroupId = "user-processor";
    options.AsyncValueDeserializer = new SchemaRegistryAvroDeserializer<User>(
        new AvroSerializerConfig(registry));
});

consumer.Subscribe("users");
while (true)
{
    var record = await consumer.ConsumeAsync();
    if (record != null)
        Console.WriteLine($"User: {record.Value.Name}");
}
```

### Looking into a Topic without its Types

A tool that shows what is in a topic has no classes for it. The same client says what there is, and `PayloadReader`
turns the keys and values of records into JSON by the schemas they name:

```csharp
IReadOnlyList<string> subjects = await registry.GetSubjectsAsync();
SchemaInfo? schema = await registry.GetTopicSchemaAsync("orders");   // the newest one of orders-value

var reader = new PayloadReader(registry, new AvroPayloadDecoder(), new MessagePackPayloadDecoder());
DecodedPayload read = await reader.ReadAsync(recordValue);
Console.WriteLine(read.Json ?? read.Error);
```

JSON needs no decoder. `AvroPayloadDecoder` comes with `Kuestenlogik.Surgewave.Schema.Registry.Serdes.Avro`,
`MessagePackPayloadDecoder` with `Kuestenlogik.Surgewave.Schema.Registry.Serdes.MessagePack`; implement
`IPayloadDecoder` for another format. Avro is written for reading, not in Avro's own JSON encoding: a union is the value
it holds, bytes are base64, a decimal is a number, and dates and times are ISO 8601. A value that cannot be decoded is
answered with the reason in `Error`; a value that names no schema is shown where it is JSON.

## Schema Types

### Avro

```json
{
  "type": "record",
  "name": "Order",
  "namespace": "com.example",
  "fields": [
    {"name": "id", "type": "long"},
    {"name": "customerId", "type": "string"},
    {"name": "amount", "type": "double"},
    {"name": "status", "type": {"type": "enum", "name": "Status", "symbols": ["PENDING", "COMPLETED"]}}
  ]
}
```

### JSON Schema

```json
{
  "$schema": "http://json-schema.org/draft-07/schema#",
  "type": "object",
  "properties": {
    "id": {"type": "integer"},
    "name": {"type": "string"},
    "email": {"type": "string", "format": "email"}
  },
  "required": ["id", "name"]
}
```

### Protobuf

```protobuf
syntax = "proto3";
package example;

message User {
  int32 id = 1;
  string name = 2;
  string email = 3;
}
```

### Additional Formats

Surgewave supports 8 additional serialization formats via Schema Registry handlers:

| Format | Type Name | Content Type | Use Case |
|--------|-----------|-------------|----------|
| Hyperion | HYPERION | application/x-hyperion | Akka.NET integration |
| MessagePack | MSGPACK | application/x-msgpack | High-performance .NET (SignalR) |
| CBOR | CBOR | application/cbor | IoT (CoAP/MQTT) |
| Bond | BOND | application/x-bond | Microsoft/Azure |
| Thrift | THRIFT | application/x-thrift | Apache/Meta |
| MemoryPack | MEMORYPACK | application/x-memorypack | Ultra-fast .NET |
| Cap'n Proto | CAPNPROTO | application/x-capnproto | Zero-copy RPC |
| Orleans | ORLEANS | application/x-orleans | Microsoft Orleans Grains |

Schemaless formats (Hyperion, MessagePack, CBOR, MemoryPack, Orleans) use the type name as a hint.
Schema-based formats (Bond, Thrift, Cap'n Proto) support schema validation and compatibility checking.

The broker and the standalone registry know Avro, JSON Schema, Protobuf, FlatBuffers and the schemaless formats. The
handlers of Bond, Thrift and Cap'n Proto are packages of their own for a registry you host, added with
`AddBondSchemaHandler()`, `AddThriftSchemaHandler()` and `AddCapnProtoSchemaHandler()`. A schema of a type the registry
has no handler for is refused with the error 42201.

All formats use the Confluent wire format: `[0x00][4-byte schema ID][payload]`.

## Best Practices

1. **Use Backward Compatibility** - Consumers can handle new data
2. **Add Optional Fields** - Never remove or rename required fields
3. **Version Subjects** - Use `-value` and `-key` suffixes
4. **Share one `SchemaRegistryClient`** - It keeps every schema it was asked for by id

## Next Steps

- [Transactions](transactions.md) - Exactly-once semantics
- [Clients](../clients/index.md) - Client integration
