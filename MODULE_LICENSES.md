# Licence per project

Everything in this repository is under the [Apache License 2.0](LICENSE). That is the split of
[ADR-011](docs/adr/011-community-enterprise-split.md): the platform is open, and the modules under the Business Source
License 1.1 have repositories of their own.

This file names the licence of every project, so that a change of one is a decision somebody can see.
`node scripts/check-licenses.mjs` compares it with the projects and runs in CI.

## Classes

| Class | What it is | Licence |
|---|---|---|
| contract | Interfaces and models that others implement or are given | always Apache-2.0 |
| format | Wire protocols, package and schema formats | always Apache-2.0 |
| client | Libraries that run inside an application of the user | always Apache-2.0 |
| sdk | What plugin and connector authors build and test with | always Apache-2.0 |
| example | Samples, templates' content, measurements | always Apache-2.0 |
| product | What operates a broker | Apache-2.0 in this repository |

The first five must stay open: without them nobody could embed Surgewave, write a plugin or keep a client in a product of
their own. For the same reason a project under Apache-2.0 must not reference one under another licence.

## Rules for a new project

- `Directory.Build.props` sets the licence of every package. A project that is to differ sets `PackageLicenseExpression` in
  its own file, and its row here says so.
- A project without a row fails the check. So does a `plugin.json` that names another licence than the row.
- Test projects have no row. They are not shipped and are under the repository's licence.

## Products and libraries

| Project | Class | Licence | Why |
|---|---|---|---|
| `src/Kuestenlogik.Surgewave.Analyzers/Kuestenlogik.Surgewave.Analyzers.csproj` | sdk | Apache-2.0 | Runs in the build of a plugin author |
| `src/Kuestenlogik.Surgewave.Api.GraphQL/Kuestenlogik.Surgewave.Api.GraphQL.csproj` | product | Apache-2.0 | An API of the running broker |
| `src/Kuestenlogik.Surgewave.Api.Grpc.Client/Kuestenlogik.Surgewave.Api.Grpc.Client.csproj` | client | Apache-2.0 | Runs in the applications that produce and consume |
| `src/Kuestenlogik.Surgewave.Api.Grpc.Mapping/Kuestenlogik.Surgewave.Api.Grpc.Mapping.csproj` | product | Apache-2.0 | Shared by the broker's API and the gateway |
| `src/Kuestenlogik.Surgewave.Api.Grpc.Server/Kuestenlogik.Surgewave.Api.Grpc.Server.csproj` | product | Apache-2.0 | An API of the running broker |
| `src/Kuestenlogik.Surgewave.Api.Grpc/Kuestenlogik.Surgewave.Api.Grpc.csproj` | contract | Apache-2.0 | The proto definitions |
| `src/Kuestenlogik.Surgewave.Api.Mcp/Kuestenlogik.Surgewave.Api.Mcp.csproj` | product | Apache-2.0 | An API of the running broker |
| `src/Kuestenlogik.Surgewave.Broker.Abstractions/Kuestenlogik.Surgewave.Broker.Abstractions.csproj` | contract | Apache-2.0 | What plugins implement and are given |
| `src/Kuestenlogik.Surgewave.Broker.Api/Kuestenlogik.Surgewave.Broker.Api.csproj` | product | Apache-2.0 | gRPC and REST API of the broker |
| `src/Kuestenlogik.Surgewave.Broker.App/Kuestenlogik.Surgewave.Broker.App.csproj` | product | Apache-2.0 | The broker as a process |
| `src/Kuestenlogik.Surgewave.Broker/Kuestenlogik.Surgewave.Broker.csproj` | product | Apache-2.0 | The broker |
| `src/Kuestenlogik.Surgewave.Build/Kuestenlogik.Surgewave.Build.csproj` | sdk | Apache-2.0 | Runs in the build of a plugin author |
| `src/Kuestenlogik.Surgewave.Cdc.Hosting/Kuestenlogik.Surgewave.Cdc.Hosting.csproj` | product | Apache-2.0 | Serves CDC in the broker |
| `src/Kuestenlogik.Surgewave.Cdc/Kuestenlogik.Surgewave.Cdc.csproj` | product | Apache-2.0 | Captures the changes of a database |
| `src/Kuestenlogik.Surgewave.Client.Abstractions/Kuestenlogik.Surgewave.Client.Abstractions.csproj` | contract | Apache-2.0 | What a library needs to use a client the application brings |
| `src/Kuestenlogik.Surgewave.Client.Hosting/Kuestenlogik.Surgewave.Client.Hosting.csproj` | client | Apache-2.0 | Runs in the applications that produce and consume |
| `src/Kuestenlogik.Surgewave.Client.Kafka/Kuestenlogik.Surgewave.Client.Kafka.csproj` | client | Apache-2.0 | Runs in the applications that produce and consume |
| `src/Kuestenlogik.Surgewave.Client/Kuestenlogik.Surgewave.Client.csproj` | client | Apache-2.0 | Runs in the applications that produce and consume |
| `src/Kuestenlogik.Surgewave.Clustering/Kuestenlogik.Surgewave.Clustering.csproj` | product | Apache-2.0 | Consensus and replication between brokers |
| `src/Kuestenlogik.Surgewave.Compatibility.Confluent.Kafka.Streams/Kuestenlogik.Surgewave.Compatibility.Confluent.Kafka.Streams.csproj` | client | Apache-2.0 | Replaces the Confluent client in an existing application |
| `src/Kuestenlogik.Surgewave.Compatibility.Confluent.Kafka/Kuestenlogik.Surgewave.Compatibility.Confluent.Kafka.csproj` | client | Apache-2.0 | Replaces the Confluent client in an existing application |
| `src/Kuestenlogik.Surgewave.Connect.Abstractions/Kuestenlogik.Surgewave.Connect.Abstractions.csproj` | contract | Apache-2.0 | Pipeline definitions and template formats |
| `src/Kuestenlogik.Surgewave.Connect.Hosting/Kuestenlogik.Surgewave.Connect.Hosting.csproj` | product | Apache-2.0 | Serves Connect in the broker |
| `src/Kuestenlogik.Surgewave.Connect.Worker/Kuestenlogik.Surgewave.Connect.Worker.csproj` | product | Apache-2.0 | The Connect worker as a process |
| `src/Kuestenlogik.Surgewave.Connect/Kuestenlogik.Surgewave.Connect.csproj` | sdk | Apache-2.0 | Connectors are written against it, also by third parties |
| `src/Kuestenlogik.Surgewave.Control.Sdk/Kuestenlogik.Surgewave.Control.Sdk.csproj` | sdk | Apache-2.0 | UI plugins are written against it |
| `src/Kuestenlogik.Surgewave.Control/Kuestenlogik.Surgewave.Control.csproj` | product | Apache-2.0 | The Control UI |
| `src/Kuestenlogik.Surgewave.Coordination/Kuestenlogik.Surgewave.Coordination.csproj` | contract | Apache-2.0 | Coordinator interfaces |
| `src/Kuestenlogik.Surgewave.Core/Kuestenlogik.Surgewave.Core.csproj` | contract | Apache-2.0 | Models and wire primitives that every client library references |
| `src/Kuestenlogik.Surgewave.Edge/Kuestenlogik.Surgewave.Edge.csproj` | product | Apache-2.0 | Synchronizes edge brokers with a central one |
| `src/Kuestenlogik.Surgewave.Gateway/Kuestenlogik.Surgewave.Gateway.csproj` | product | Apache-2.0 | The gateway as a process |
| `src/Kuestenlogik.Surgewave.Hosting/Kuestenlogik.Surgewave.Hosting.csproj` | product | Apache-2.0 | Hosts a broker in an ASP.NET Core application |
| `src/Kuestenlogik.Surgewave.Linq/Kuestenlogik.Surgewave.Linq.csproj` | client | Apache-2.0 | Queries topics from an application |
| `src/Kuestenlogik.Surgewave.Marketplace/Kuestenlogik.Surgewave.Marketplace.csproj` | product | Apache-2.0 | The marketplace as a process |
| `src/Kuestenlogik.Surgewave.Pipelines/Kuestenlogik.Surgewave.Pipelines.csproj` | client | Apache-2.0 | Pipelines are written in the user's own project |
| `src/Kuestenlogik.Surgewave.Plugins.Marketplace/Kuestenlogik.Surgewave.Plugins.Marketplace.csproj` | product | Apache-2.0 | Finds and installs plugins |
| `src/Kuestenlogik.Surgewave.Plugins.Packaging.Hosting/Kuestenlogik.Surgewave.Plugins.Packaging.Hosting.csproj` | sdk | Apache-2.0 | Reads the defaults that a plugin package brings |
| `src/Kuestenlogik.Surgewave.Plugins.Packaging.Testing/Kuestenlogik.Surgewave.Plugins.Packaging.Testing.csproj` | sdk | Apache-2.0 | Contract tests for a third party's package signer |
| `src/Kuestenlogik.Surgewave.Plugins.Packaging/Kuestenlogik.Surgewave.Plugins.Packaging.csproj` | format | Apache-2.0 | The .swpkg package format |
| `src/Kuestenlogik.Surgewave.Plugins.Repository/Kuestenlogik.Surgewave.Plugins.Repository.csproj` | product | Apache-2.0 | Finds and installs plugins |
| `src/Kuestenlogik.Surgewave.Plugins/Kuestenlogik.Surgewave.Plugins.csproj` | contract | Apache-2.0 | What every plugin implements |
| `src/Kuestenlogik.Surgewave.Protocol.Amqp/Kuestenlogik.Surgewave.Protocol.Amqp.csproj` | product | Apache-2.0 | A protocol the broker serves |
| `src/Kuestenlogik.Surgewave.Protocol.Kafka/Kuestenlogik.Surgewave.Protocol.Kafka.csproj` | format | Apache-2.0 | The messages of the Kafka wire protocol; the Kafka client references it |
| `src/Kuestenlogik.Surgewave.Protocol.Mqtt/Kuestenlogik.Surgewave.Protocol.Mqtt.csproj` | product | Apache-2.0 | A protocol the broker serves |
| `src/Kuestenlogik.Surgewave.Protocol.Native/Kuestenlogik.Surgewave.Protocol.Native.csproj` | format | Apache-2.0 | The native wire protocol; the client references it |
| `src/Kuestenlogik.Surgewave.Protocol.PostgreSql/Kuestenlogik.Surgewave.Protocol.PostgreSql.csproj` | product | Apache-2.0 | A protocol the broker serves |
| `src/Kuestenlogik.Surgewave.Protocol.Quic/Kuestenlogik.Surgewave.Protocol.Quic.csproj` | product | Apache-2.0 | A protocol the broker serves |
| `src/Kuestenlogik.Surgewave.Protocol.WebSocket/Kuestenlogik.Surgewave.Protocol.WebSocket.csproj` | product | Apache-2.0 | A protocol the broker serves |
| `src/Kuestenlogik.Surgewave.Protocol/Kuestenlogik.Surgewave.Protocol.csproj` | contract | Apache-2.0 | Protocol interfaces and primitives |
| `src/Kuestenlogik.Surgewave.Runtime/Kuestenlogik.Surgewave.Runtime.csproj` | product | Apache-2.0 | Starts a broker inside a process |
| `src/Kuestenlogik.Surgewave.Schema.Registry.App/Kuestenlogik.Surgewave.Schema.Registry.App.csproj` | product | Apache-2.0 | The schema registry as a process |
| `src/Kuestenlogik.Surgewave.Schema.Registry.Client/Kuestenlogik.Surgewave.Schema.Registry.Client.csproj` | client | Apache-2.0 | Runs in the applications that produce and consume |
| `src/Kuestenlogik.Surgewave.Schema.Registry.Handlers.Avro/Kuestenlogik.Surgewave.Schema.Registry.Handlers.Avro.csproj` | format | Apache-2.0 | Reads and compares schemas of one format |
| `src/Kuestenlogik.Surgewave.Schema.Registry.Handlers.Bond/Kuestenlogik.Surgewave.Schema.Registry.Handlers.Bond.csproj` | format | Apache-2.0 | Reads and compares schemas of one format |
| `src/Kuestenlogik.Surgewave.Schema.Registry.Handlers.CapnProto/Kuestenlogik.Surgewave.Schema.Registry.Handlers.CapnProto.csproj` | format | Apache-2.0 | Reads and compares schemas of one format |
| `src/Kuestenlogik.Surgewave.Schema.Registry.Handlers.FlatBuffers/Kuestenlogik.Surgewave.Schema.Registry.Handlers.FlatBuffers.csproj` | format | Apache-2.0 | Reads and compares schemas of one format |
| `src/Kuestenlogik.Surgewave.Schema.Registry.Handlers.Json/Kuestenlogik.Surgewave.Schema.Registry.Handlers.Json.csproj` | format | Apache-2.0 | Reads and compares schemas of one format |
| `src/Kuestenlogik.Surgewave.Schema.Registry.Handlers.Protobuf/Kuestenlogik.Surgewave.Schema.Registry.Handlers.Protobuf.csproj` | format | Apache-2.0 | Reads and compares schemas of one format |
| `src/Kuestenlogik.Surgewave.Schema.Registry.Handlers.Schemaless/Kuestenlogik.Surgewave.Schema.Registry.Handlers.Schemaless.csproj` | format | Apache-2.0 | Reads and compares schemas of one format |
| `src/Kuestenlogik.Surgewave.Schema.Registry.Handlers.Thrift/Kuestenlogik.Surgewave.Schema.Registry.Handlers.Thrift.csproj` | format | Apache-2.0 | Reads and compares schemas of one format |
| `src/Kuestenlogik.Surgewave.Schema.Registry.Hosting/Kuestenlogik.Surgewave.Schema.Registry.Hosting.csproj` | product | Apache-2.0 | Serves the schema registry |
| `src/Kuestenlogik.Surgewave.Schema.Registry.Plugin/Kuestenlogik.Surgewave.Schema.Registry.Plugin.csproj` | product | Apache-2.0 | The schema registry as a broker plugin |
| `src/Kuestenlogik.Surgewave.Schema.Registry.Serdes.Avro/Kuestenlogik.Surgewave.Schema.Registry.Serdes.Avro.csproj` | client | Apache-2.0 | Serializes in the applications that produce and consume |
| `src/Kuestenlogik.Surgewave.Schema.Registry.Serdes.Bond/Kuestenlogik.Surgewave.Schema.Registry.Serdes.Bond.csproj` | client | Apache-2.0 | Serializes in the applications that produce and consume |
| `src/Kuestenlogik.Surgewave.Schema.Registry.Serdes.CapnProto/Kuestenlogik.Surgewave.Schema.Registry.Serdes.CapnProto.csproj` | client | Apache-2.0 | Serializes in the applications that produce and consume |
| `src/Kuestenlogik.Surgewave.Schema.Registry.Serdes.Cbor/Kuestenlogik.Surgewave.Schema.Registry.Serdes.Cbor.csproj` | client | Apache-2.0 | Serializes in the applications that produce and consume |
| `src/Kuestenlogik.Surgewave.Schema.Registry.Serdes.FlatBuffers/Kuestenlogik.Surgewave.Schema.Registry.Serdes.FlatBuffers.csproj` | client | Apache-2.0 | Serializes in the applications that produce and consume |
| `src/Kuestenlogik.Surgewave.Schema.Registry.Serdes.Hyperion/Kuestenlogik.Surgewave.Schema.Registry.Serdes.Hyperion.csproj` | client | Apache-2.0 | Serializes in the applications that produce and consume |
| `src/Kuestenlogik.Surgewave.Schema.Registry.Serdes.Json/Kuestenlogik.Surgewave.Schema.Registry.Serdes.Json.csproj` | client | Apache-2.0 | Serializes in the applications that produce and consume |
| `src/Kuestenlogik.Surgewave.Schema.Registry.Serdes.MemoryPack/Kuestenlogik.Surgewave.Schema.Registry.Serdes.MemoryPack.csproj` | client | Apache-2.0 | Serializes in the applications that produce and consume |
| `src/Kuestenlogik.Surgewave.Schema.Registry.Serdes.MessagePack/Kuestenlogik.Surgewave.Schema.Registry.Serdes.MessagePack.csproj` | client | Apache-2.0 | Serializes in the applications that produce and consume |
| `src/Kuestenlogik.Surgewave.Schema.Registry.Serdes.Orleans/Kuestenlogik.Surgewave.Schema.Registry.Serdes.Orleans.csproj` | client | Apache-2.0 | Serializes in the applications that produce and consume |
| `src/Kuestenlogik.Surgewave.Schema.Registry.Serdes.Protobuf/Kuestenlogik.Surgewave.Schema.Registry.Serdes.Protobuf.csproj` | client | Apache-2.0 | Serializes in the applications that produce and consume |
| `src/Kuestenlogik.Surgewave.Schema.Registry.Serdes.Thrift/Kuestenlogik.Surgewave.Schema.Registry.Serdes.Thrift.csproj` | client | Apache-2.0 | Serializes in the applications that produce and consume |
| `src/Kuestenlogik.Surgewave.Schema.Registry/Kuestenlogik.Surgewave.Schema.Registry.csproj` | product | Apache-2.0 | The schema registry |
| `src/Kuestenlogik.Surgewave.Sdk/Kuestenlogik.Surgewave.Sdk.csproj` | sdk | Apache-2.0 | What a plugin author references |
| `src/Kuestenlogik.Surgewave.Setup/Kuestenlogik.Surgewave.Setup.csproj` | product | Apache-2.0 | Generates the installation of a cluster |
| `src/Kuestenlogik.Surgewave.SourceGenerators/Kuestenlogik.Surgewave.SourceGenerators.csproj` | sdk | Apache-2.0 | Generates code into the user's project |
| `src/Kuestenlogik.Surgewave.Storage.Disaggregated/Kuestenlogik.Surgewave.Storage.Disaggregated.csproj` | product | Apache-2.0 | Stores topics in shared storage |
| `src/Kuestenlogik.Surgewave.Storage.Engine.FileSystem/Kuestenlogik.Surgewave.Storage.Engine.FileSystem.csproj` | product | Apache-2.0 | A storage engine of the broker |
| `src/Kuestenlogik.Surgewave.Storage.Engine.Lmdb/Kuestenlogik.Surgewave.Storage.Engine.Lmdb.csproj` | product | Apache-2.0 | A storage engine of the broker |
| `src/Kuestenlogik.Surgewave.Storage.Engine.Memory/Kuestenlogik.Surgewave.Storage.Engine.Memory.csproj` | product | Apache-2.0 | A storage engine of the broker |
| `src/Kuestenlogik.Surgewave.Storage.Engine.RocksDb/Kuestenlogik.Surgewave.Storage.Engine.RocksDb.csproj` | product | Apache-2.0 | A storage engine of the broker |
| `src/Kuestenlogik.Surgewave.Storage.Engine.S3/Kuestenlogik.Surgewave.Storage.Engine.S3.csproj` | product | Apache-2.0 | A storage engine of the broker |
| `src/Kuestenlogik.Surgewave.Storage.Engine.Sqlite/Kuestenlogik.Surgewave.Storage.Engine.Sqlite.csproj` | product | Apache-2.0 | A storage engine of the broker |
| `src/Kuestenlogik.Surgewave.Storage.Engine/Kuestenlogik.Surgewave.Storage.Engine.csproj` | contract | Apache-2.0 | What a storage engine implements |
| `src/Kuestenlogik.Surgewave.Storage.Tiering/Kuestenlogik.Surgewave.Storage.Tiering.csproj` | product | Apache-2.0 | Moves old segments to cheaper storage |
| `src/Kuestenlogik.Surgewave.Storage/Kuestenlogik.Surgewave.Storage.csproj` | contract | Apache-2.0 | What a storage provider implements |
| `src/Kuestenlogik.Surgewave.Streams.InteractiveQueries.Hosting/Kuestenlogik.Surgewave.Streams.InteractiveQueries.Hosting.csproj` | client | Apache-2.0 | Runs inside a Streams application |
| `src/Kuestenlogik.Surgewave.Streams.InteractiveQueries/Kuestenlogik.Surgewave.Streams.InteractiveQueries.csproj` | client | Apache-2.0 | Runs inside a Streams application |
| `src/Kuestenlogik.Surgewave.Streams.Linq/Kuestenlogik.Surgewave.Streams.Linq.csproj` | client | Apache-2.0 | Queries state stores from an application |
| `src/Kuestenlogik.Surgewave.Streams/Kuestenlogik.Surgewave.Streams.csproj` | client | Apache-2.0 | Stream processing runs inside the application |
| `src/Kuestenlogik.Surgewave.Testing.Chaos/Kuestenlogik.Surgewave.Testing.Chaos.csproj` | sdk | Apache-2.0 | Runs in the user's test projects |
| `src/Kuestenlogik.Surgewave.Testing.Network/Kuestenlogik.Surgewave.Testing.Network.csproj` | sdk | Apache-2.0 | Runs in the user's test projects |
| `src/Kuestenlogik.Surgewave.Testing/Kuestenlogik.Surgewave.Testing.csproj` | sdk | Apache-2.0 | Runs in the user's test projects |
| `src/Kuestenlogik.Surgewave.Tool/Kuestenlogik.Surgewave.Tool.csproj` | product | Apache-2.0 | Operates a broker from the command line |
| `src/Kuestenlogik.Surgewave.Transport.Quic/Kuestenlogik.Surgewave.Transport.Quic.csproj` | client | Apache-2.0 | The client connects through it |
| `src/Kuestenlogik.Surgewave.Transport.Tcp/Kuestenlogik.Surgewave.Transport.Tcp.csproj` | client | Apache-2.0 | The client connects through it |
| `src/Kuestenlogik.Surgewave.Transport/Kuestenlogik.Surgewave.Transport.csproj` | contract | Apache-2.0 | Transport interfaces |
| `src/Kuestenlogik.Surgewave.Wasm.Hosting/Kuestenlogik.Surgewave.Wasm.Hosting.csproj` | product | Apache-2.0 | Serves WebAssembly modules in the broker |
| `src/Kuestenlogik.Surgewave.Wasm/Kuestenlogik.Surgewave.Wasm.csproj` | product | Apache-2.0 | Runs WebAssembly modules in the broker |

## Samples, templates and benchmarks

| Project | Class | Licence | Why |
|---|---|---|---|
| `benchmarks/Kuestenlogik.Surgewave.Benchmarks.Comparison/Kuestenlogik.Surgewave.Benchmarks.Comparison.csproj` | example | Apache-2.0 | Lets anyone repeat the published measurements |
| `benchmarks/Kuestenlogik.Surgewave.Benchmarks.Integration/Kuestenlogik.Surgewave.Benchmarks.Integration.csproj` | example | Apache-2.0 | Lets anyone repeat the published measurements |
| `benchmarks/Kuestenlogik.Surgewave.Benchmarks.Latency/Kuestenlogik.Surgewave.Benchmarks.Latency.csproj` | example | Apache-2.0 | Lets anyone repeat the published measurements |
| `benchmarks/Kuestenlogik.Surgewave.Benchmarks.Public/Kuestenlogik.Surgewave.Benchmarks.Public.csproj` | example | Apache-2.0 | Lets anyone repeat the published measurements |
| `benchmarks/Kuestenlogik.Surgewave.Benchmarks.PublicTool/Kuestenlogik.Surgewave.Benchmarks.PublicTool.csproj` | example | Apache-2.0 | Lets anyone repeat the published measurements |
| `benchmarks/Kuestenlogik.Surgewave.Benchmarks.QuicVsTcp/Kuestenlogik.Surgewave.Benchmarks.QuicVsTcp.csproj` | example | Apache-2.0 | Lets anyone repeat the published measurements |
| `benchmarks/Kuestenlogik.Surgewave.Benchmarks.RealWorld/Kuestenlogik.Surgewave.Benchmarks.RealWorld.csproj` | example | Apache-2.0 | Lets anyone repeat the published measurements |
| `benchmarks/Kuestenlogik.Surgewave.Benchmarks.Regression/Kuestenlogik.Surgewave.Benchmarks.Regression.csproj` | example | Apache-2.0 | Lets anyone repeat the published measurements |
| `benchmarks/Kuestenlogik.Surgewave.Benchmarks.Storage/Kuestenlogik.Surgewave.Benchmarks.Storage.csproj` | example | Apache-2.0 | Lets anyone repeat the published measurements |
| `benchmarks/Kuestenlogik.Surgewave.Benchmarks.Streams/Kuestenlogik.Surgewave.Benchmarks.Streams.csproj` | example | Apache-2.0 | Lets anyone repeat the published measurements |
| `benchmarks/Kuestenlogik.Surgewave.Benchmarks.Transport/Kuestenlogik.Surgewave.Benchmarks.Transport.csproj` | example | Apache-2.0 | Lets anyone repeat the published measurements |
| `benchmarks/Kuestenlogik.Surgewave.Benchmarks.Unit/Kuestenlogik.Surgewave.Benchmarks.Unit.csproj` | example | Apache-2.0 | Lets anyone repeat the published measurements |
| `benchmarks/Kuestenlogik.Surgewave.Benchmarks/Kuestenlogik.Surgewave.Benchmarks.csproj` | example | Apache-2.0 | Lets anyone repeat the published measurements |
| `samples/Kuestenlogik.Surgewave.Samples.BrokerPlugin/Kuestenlogik.Surgewave.Samples.BrokerPlugin.csproj` | example | Apache-2.0 | Shows how to write against the contracts; meant to be copied |
| `samples/Kuestenlogik.Surgewave.Samples.PipelineAsCode/Kuestenlogik.Surgewave.Samples.PipelineAsCode.csproj` | example | Apache-2.0 | Shows how to write against the contracts; meant to be copied |
| `samples/Kuestenlogik.Surgewave.Samples.ProtocolPlugin/Kuestenlogik.Surgewave.Samples.ProtocolPlugin.csproj` | example | Apache-2.0 | Shows how to write against the contracts; meant to be copied |
| `samples/Kuestenlogik.Surgewave.Samples.StorageEngine/Kuestenlogik.Surgewave.Samples.StorageEngine.csproj` | example | Apache-2.0 | Shows how to write against the contracts; meant to be copied |
| `templates/Kuestenlogik.Surgewave.Templates/Kuestenlogik.Surgewave.Templates.csproj` | sdk | Apache-2.0 | Creates projects that belong to whoever runs it |
| `templates/Kuestenlogik.Surgewave.Templates/content/surgewave-broker-plugin/MyPlugin.csproj` | example | Apache-2.0 | Becomes the user's own project |
| `templates/Kuestenlogik.Surgewave.Templates/content/surgewave-protocol-plugin/MyProtocol.csproj` | example | Apache-2.0 | Becomes the user's own project |
| `templates/Kuestenlogik.Surgewave.Templates/content/surgewave-storage-engine/MyEngine.csproj` | example | Apache-2.0 | Becomes the user's own project |
