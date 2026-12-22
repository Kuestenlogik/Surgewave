# Tokens and Roles on the REST and gRPC API

The broker's REST and gRPC API is open to everybody who reaches its port, unless it is told to ask for a token. With
`Surgewave:Security:RestApiAuth` it takes the JWTs of an OIDC issuer. What a token may do depends on the roles in it, and
is the same over gRPC, its REST form, a stream over a WebSocket and a tool of the [MCP server](../ai/mcp-server.md).

```json
{
  "Surgewave": {
    "Security": {
      "RestApiAuth": {
        "Enabled": true,
        "Issuer": "https://auth.example.com/realms/surgewave",
        "Audience": "surgewave-broker"
      }
    }
  }
}
```

| Setting under `Surgewave:Security:RestApiAuth` | Default | Description |
|---|---|---|
| `Enabled` | `false` | Ask for a token |
| `Issuer` | `Security:OAuth2:Issuer` | The issuer whose tokens are accepted. The broker does not start without one |
| `Audience` | `Security:OAuth2:Audience` | The audience a token must be for. The broker does not start without one |
| `JwksUri` | discovered from the issuer | Another address of the issuer's metadata |
| `RolesClaim` | `roles` | The claim with the roles |
| `RequiredRole` | `surgewave-admin` | The administrator's role, which may change everything |
| `AnonymousPathPrefixes` | `/health`, `/metrics`, `/sd-targets` | Paths that need no token |
| `RequireHttpsMetadata` | `true` | Fetch the issuer's metadata over HTTPS only |
| `ClockSkewMinutes` | `5` | How far the clocks of issuer and broker may differ |

An issuer signs tokens for all its applications. `Audience` keeps out those that are meant for another one. In Keycloak
an access token gets the audience from an *Audience* mapper in a client scope; in Entra ID it is the application ID URI or
the client ID of the API.

## What a role may change

Reading takes a valid token and no role. That includes a `POST` that only carries a question in its body, such as looking
up a schema, checking its compatibility, fetching records or a one-shot SQL query. A change takes one of these roles, or
the administrator's:

| Role | May change |
|---|---|
| `surgewave-topics` | Topics and their configuration, consumer groups and their offsets, queues, key-value buckets and object stores. Producing too |
| `surgewave-clients` | What applications do: produce, commit offsets, take part in consumer groups, transactions, entries of key-value buckets, messages to a pipeline's chat |
| `surgewave-connectors` | Connectors and CDC sources |
| `surgewave-pipelines` | Pipelines |
| `surgewave-acl` | ACLs |
| `surgewave-schemas` | Subjects, schemas, compatibility and schema links |
| `surgewave-quotas` | Quotas and bandwidth quotas |
| `surgewave-plugins` | Plugin packages and WebAssembly plugins |

Everything else is for the administrator alone: the brokers' configuration, elections, reassignments, the voters of the
metadata log, compaction, rolling upgrades, cluster links, cruise control and auto-tuning, continuous SQL queries,
GraphQL, and which signing keys and package repositories are trusted. So is every endpoint that says nothing else.

A caller without a token gets `401`, one without the role `403`.

[Control](../operations/control.md) has the same roles for its pages, without `surgewave-clients`. It sends the token of the
signed-in user to the broker, so that a role of the issuer holds in both. A role that is assigned on Control's page *Roles*
holds in Control only: the broker sees the token, not Control's assignments. A user who changes something through Control
needs the role in the token as well.

## Endpoints of a plugin

An endpoint that a plugin maps asks for a token like all others, and for the administrator's role where its verb is not a
`GET`. Metadata of `Kuestenlogik.Surgewave.Plugins` says otherwise:

```csharp
app.MapPost("/reports", Create).WithMetadata(new ChangesTakeRole(SurgewaveRoles.Topics));
app.MapPost("/reports/search", Search).WithMetadata(new ActsAs(HttpMethods.Get)); // only reads
```

A gRPC service of a plugin says the same with metadata on `MapGrpcService<T>()`.

## Without tokens

With `Enabled` off, every request is answered. Only the endpoints that decide what the broker trusts take changes from the
same machine alone, see [Plugin Signing](plugin-signing.md#who-may-change-the-trust-store).
