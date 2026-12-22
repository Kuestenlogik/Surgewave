# The public API of the contract assemblies

Plugins, connectors and storage engines in other repositories are built against these assemblies. What is public in them is
a promise, so it is written down, and a change to it is something you decide and a reviewer sees.

| Package | What is built against it |
|---|---|
| `Kuestenlogik.Surgewave.Core` | Everything: records, topics, the partition log, configuration |
| `Kuestenlogik.Surgewave.Plugins` | Every plugin |
| `Kuestenlogik.Surgewave.Broker.Abstractions` | Broker plugins |
| `Kuestenlogik.Surgewave.Coordination` | Protocol plugins that serve groups and transactions |
| `Kuestenlogik.Surgewave.Protocol`, `Kuestenlogik.Surgewave.Transport` | Protocol and transport plugins |
| `Kuestenlogik.Surgewave.Storage`, `Kuestenlogik.Surgewave.Storage.Engine` | Storage engines and tiering providers |
| `Kuestenlogik.Surgewave.Client.Abstractions` | Libraries that use a client the application brings |
| `Kuestenlogik.Surgewave.Connect.Abstractions` | Connectors and pipeline tools |

They are the projects of class `contract` in [MODULE_LICENSES.md](https://github.com/Kuestenlogik/Surgewave/blob/main/MODULE_LICENSES.md).
`Kuestenlogik.Surgewave.Api.Grpc` is one as well, but its surface is generated: there the `.proto` files are the contract. The broker
and the Kafka protocol are not on the list. Their public types may change without notice.

## How it works

Each of the projects has two files next to its project file:

- `PublicAPI.Shipped.txt`: the public surface of the last release.
- `PublicAPI.Unshipped.txt`: what has changed since. A line that begins with `*REMOVED*` takes a shipped member away.

`Microsoft.CodeAnalysis.PublicApiAnalyzers` compares them with the code during the build.

| The build says | It means | What to do |
|---|---|---|
| `RS0016` | A public member is in neither file | Make it `internal`, or add it to `PublicAPI.Unshipped.txt` |
| `RS0017` | A declared member is gone or looks different | If it was never released, delete its line. If it was, add `*REMOVED*` and the line to `PublicAPI.Unshipped.txt` |

The code fix of the IDE writes the lines. On the command line:

```bash
dotnet format analyzers src/Kuestenlogik.Surgewave.Core --diagnostics RS0016 --severity warn
```

A removed or changed member breaks plugins that were built before. Before 1.0 that is allowed, and it needs an entry
under *Breaking changes* in `docs/release-notes/upcoming.md`.

After a release, `node scripts/public-api.mjs ship` moves the unshipped lines to the shipped files. It belongs to the
[steps after the publish](../release-notes/README.md#tag-time-flow).

## The Kafka protocol stays optional

The Kafka protocol is a plugin of the broker, and a package of its own next to the client. A native client does not carry it.
A project under `src/` that has `Kuestenlogik.Surgewave.Client.Kafka` or `Kuestenlogik.Surgewave.Protocol.Kafka` among its references, directly or
through another project, fails to build with `SURGEWAVE0130` unless it declares that it is meant to:

```xml
<CarriesKafkaProtocol>true</CarriesKafkaProtocol>
```

The client finds the Kafka client by its name at run time, as `SurgewaveClientBuilder` in the contracts finds the client. Each
name is a constant in the call to `Type.GetType`, and that is what keeps the type in an application that is published trimmed or as native code. CI publishes
`tests/Kuestenlogik.Surgewave.Client.TrimmedApp` trimmed and runs it. A name that is put together at run time fails there with
`IL2057`.
