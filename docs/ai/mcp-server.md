# MCP Server

The broker has a server for the [Model Context Protocol](https://modelcontextprotocol.io/), with which an AI agent uses
the cluster: it lists topics, writes and reads records, changes configuration, looks at consumer groups or the quorum.

Each tool is one call of the gRPC API, beside its REST form and the CLI. The tools are read from the same definitions
the gRPC API is built from, so a new call is a tool as well. The server implements nothing itself: a tool sends the
gRPC call through the broker as a request of its own, and what holds for that call holds for the tool.

## Enable it

```json
{
  "Surgewave": {
    "Mcp": {
      "Enabled": true
    }
  }
}
```

The server is then at `/mcp` on the broker's HTTP port, over Streamable HTTP, and keeps no session: any broker of a
cluster answers any request, also behind a load balancer. An MCP client is given the address:

```json
{
  "mcpServers": {
    "surgewave": {
      "type": "http",
      "url": "http://localhost:9093/mcp",
      "headers": { "Authorization": "Bearer <token>" }
    }
  }
}
```

The header is needed only where the broker asks for a token.

| Key | Default | Description |
|-----|---------|-------------|
| `Surgewave:Mcp:Enabled` | `false` | Enable the MCP server |
| `Surgewave:Mcp:Path` | `/mcp` | HTTP path of the server |
| `Surgewave:Mcp:AllowedOrigins` | none | Web origins whose pages may call the server, as `https://agent.example.com` |

## Tools

A tool is named after the service and the call: `ClusterService.DescribeQuorum` is `cluster_describe_quorum`. Its
arguments are the fields of the request in the JSON form the REST API has (`nodeId`; the name in the `.proto` file,
`node_id`, is taken too), and it answers with the response in the same form, as text and as structured content.

| Services | Tools begin with |
|---|---|
| `ClusterService`, `AdminService` | `cluster_`, `admin_` |
| `TopicService` | `topic_` |
| `ProducerService`, `ConsumerService` | `producer_`, `consumer_` |
| `ConsumerGroupService`, `TransactionService` | `consumer_group_`, `transaction_` |
| `SchemaRegistryService`, `ConnectService` | `schema_registry_`, `connect_` |
| `QuotaService`, `SecurityService` | `quota_`, `security_` |

A tool that only reads is marked `readOnlyHint`, every other one `destructiveHint`, by which a client decides what it
asks its user about.

Keys and values of records are base64, as in the REST API. 64-bit numbers are answered as strings and taken as either.

### Pages

A tool that reads a list takes `pageSize` (1 to 1000, 100 where it is absent) and `pageToken`. Where there is more, the
answer has a `nextPageToken`, which is handed in for the next page. Where an answer has several lists, a page is cut
from each at the same place. The list is read anew for each page, so an entry that comes or goes in between may move
one across the edge of a page.

### Streams

MCP has no stream of answers. `consumer_consume` and `cluster_watch_health` listen until `pageSize` messages have
come (1 to 1000, 10 where it is absent) or `waitMs` has passed (up to 60000, 5000 where it is absent), then end the call
and answer with `messages` and whether the broker had `ended` the stream. A message of `consumer_consume` holds up to
`maxRecords` records; go on with the `offset` after the last one.

`producer_produce_batch` takes what it sends as the array `messages`.

`ProduceStream` and `ConsumeStream` are a conversation in both directions and have no tool. What they do is there as
`producer_produce_batch` and `consumer_consume`.

## Rights, audit and errors

- **Authentication.** With `Surgewave:Security:RestApiAuth:Enabled` the server takes a bearer token, as the REST API
  does, and refuses a request without one with `401`. The token of the caller goes with every call, so the broker sees
  the agent's user, not one of the server. There is no authorization flow of MCP: the client is given the token.
- **Rights.** A tool takes what the REST form of its call takes. With a token without a role, tools that only read are
  answered and the others refused; [a role](../security/rest-api.md) opens those of its area. The quorum calls ask for `DESCRIBE` and `ALTER` on the
  cluster, see [Rights and audit](../raft/voter-changes.md#rights-and-audit).
- **Audit.** What the audit log records of a call, it records of the tool, with the user and the address of the caller.
- **Errors.** A call that fails or is refused is an answer with `isError`: either the response with its `status`, or
  the status of the gRPC call and its message, as in `PermissionDenied: ...`. An argument that the call does not have is
  refused with `InvalidArgument`.
- **Without authentication** whoever reaches the HTTP port has every tool, as they have the REST API. A request a
  browser sends for a web page is refused unless `AllowedOrigins` names its origin, so that a page someone opens
  cannot reach the broker on their machine.
