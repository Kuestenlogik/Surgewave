# WebSocket Protocol Plugin

`kuestenlogik.surgewave.protocol.websocket` — exposes Surgewave topics over WebSocket
endpoints, so browser-based clients (or any environment with a WebSocket
library) can produce and consume directly without needing a Surgewave or Kafka
client. The endpoints share the broker's HTTP port — no separate TCP
listener.

## Installation

```bash
surgewave plugins install kuestenlogik.surgewave.protocol.websocket-<version>.swpkg
```

## Configuration

Section: `Surgewave:WebSocket`. Every field has a recommended default in
`pluginsettings.json`.

| Field | Default | Description |
|---|---|---|
| `Enabled` | `false` | Master switch. Set to `true` to register the WebSocket endpoints with the broker's HTTP host. |
| `Path` | `"/ws"` | Base path for WebSocket endpoints. Three sub-routes are mounted: `<path>/produce/{topic}`, `<path>/consume/{topic}`, `<path>/subscribe`. |
| `MaxMessageSizeBytes` | `1048576` (1 MB) | Maximum WebSocket frame size accepted from clients. |
| `PingInterval` | `00:00:30` (30 s) | Interval between server-initiated WebSocket ping frames to keep idle connections alive. |
| `MaxConnections` | `5000` | Maximum concurrent WebSocket connections across all sub-routes. |

### Minimal config

```json
{
  "Surgewave": {
    "WebSocket": { "Enabled": true }
  }
}
```

The WebSocket endpoints register at `/ws/produce/{topic}`,
`/ws/consume/{topic}` and `/ws/subscribe` on the broker's HTTP host.

### Browser-side example

```javascript
// Produce
const producer = new WebSocket("ws://broker:9093/ws/produce/orders");
producer.onopen = () => producer.send(JSON.stringify({ key: "42", value: { id: 42, total: 99.99 } }));

// Consume
const consumer = new WebSocket("ws://broker:9093/ws/consume/orders");
consumer.onmessage = (event) => console.log("got:", event.data);
```

A page of the broker's own origin may do this. Pages of other origins are refused with `403`, unless
`Surgewave:Security:WebSocketOrigins` names them:

```json
{
  "Surgewave": {
    "Security": { "WebSocketOrigins": ["https://dashboard.example.com"] }
  }
}
```

### Messages

A produced message is one record. A record with a key goes to the partition Kafka's own clients choose for that key, so the records of one key stay in order, whatever protocol they are written over. A record without a key goes to partition 0, which keeps all of them in order. Where another broker leads the partition, the record is handed on to it.

A consumer gets the records of every partition of the topic, those that are committed, in order within a partition.
Each arrives as an object with `topic`, `partition`, `offset`, `key`, `value`, `headers` and `timestamp`.

`/ws/subscribe` follows several topics on one connection:

```json
{ "action": "subscribe", "topics": ["orders", "invoices"],
  "offsets": { "orders": -2, "orders:3": 1200 } }
```

An offset is where every partition of the topic starts, and `topic:partition` names one partition, which goes first.
`-1` is the end, which is the default, and `-2` the beginning.

### Custom path

If you proxy through a reverse proxy that already mounts `/ws` for something
else, set a different path:

```json
{
  "Surgewave": {
    "WebSocket": {
      "Enabled": true,
      "Path": "/surgewave/ws",
      "MaxConnections": 50000
    }
  }
}
```

## Rights

Where the REST API asks for a token (`Surgewave:Security:RestApiAuth:Enabled`), `/ws/consume` and `/ws/subscribe` take
any valid one, and `/ws/produce` one with the role `surgewave-clients`, `surgewave-topics` or the administrator's, as
producing [over REST](../../security/rest-api.md) does. The token is in the
`Authorization` header, which a web page cannot set for a WebSocket.

## TLS

WebSocket TLS is handled by Kestrel, the same way as HTTPS for any other
endpoint on the broker. Configure the listening URL in
`Surgewave:Kestrel:Endpoints` to use `https://`.

## Operations

```bash
surgewave plugins show kuestenlogik.surgewave.protocol.websocket
surgewave config view appsettings.json --explain
surgewave config validate appsettings.json
```

## Reference

- Source: `src/Kuestenlogik.Surgewave.Protocol.WebSocket/`
- Config class: `WebSocketConfig.cs`
