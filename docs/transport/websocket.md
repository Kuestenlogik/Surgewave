# WebSocket

There are two ways to a topic over a WebSocket, both on the broker's HTTP port:

| | Streams of the gRPC API | WebSocket plugin |
|---|---|---|
| Path | `/v3/streams/...` | `/ws/...` |
| Enabled | always, as the REST API | with `Surgewave:WebSocket:Enabled` |
| Keys and values | base64, any bytes | text and JSON |
| Reads | one partition, with pause, resume and seek | every partition of a topic, only what is committed |
| Answer to a record | its offset, or why it was refused | only why it was refused |
| For | clients that want the gRPC API without gRPC | web pages |

They stand beside each other on purpose. Both write through the same code of the broker, as gRPC and REST do. The
plugin follows whole topics and leaves out what a transaction has not committed, which no call of the gRPC API does.

## Streams of the gRPC API

Three calls of the gRPC API take a stream of messages from the client, for which REST has no request. Their HTTP form
is a WebSocket around the same call, with the same rights and errors:

| Call | Path |
|---|---|
| `ProducerService.ProduceBatch` | `/v3/streams/producer/produce-batch` |
| `ProducerService.ProduceStream` | `/v3/streams/producer/produce-stream` |
| `ConsumerService.ConsumeStream` | `/v3/streams/consumer/consume-stream` |

Every text message is one message of the call in the JSON form the REST API has, in both directions.

```javascript
const records = new WebSocket("ws://localhost:9093/v3/streams/producer/produce-batch");
records.onopen = () => {
  records.send(JSON.stringify({ topic: "orders", record: { key: btoa("42"), value: btoa("first") } }));
  records.send(JSON.stringify({ topic: "orders", record: { key: btoa("42"), value: btoa("second") } }));
  records.send("");                                      // no more records come
};
records.onmessage = (event) => console.log(JSON.parse(event.data).successfulRecords);

const consumer = new WebSocket("ws://localhost:9093/v3/streams/consumer/consume-stream");
consumer.onopen = () =>
  consumer.send(JSON.stringify({ type: "START", topic: "orders", partition: 0, offset: 0 }));
consumer.onmessage = (event) => console.log(JSON.parse(event.data).records);
```

**The end.** An empty message says that no more messages come, and the answer is still sent: this is how
`ProduceBatch` is told to answer. Closing the WebSocket says the same and, for a call that reads, ends it. A client
other than a browser may close its side and read on. The broker closes the WebSocket once the call has ended:

| Code | Meaning |
|---|---|
| `1000` | The call has ended well |
| `1001` | The broker stops |
| `4000` and the gRPC status code | The call failed, and the reason names the status: `4007` `PermissionDenied: ...`. A message that is no JSON of the call is `4003` `InvalidArgument: ...` |

A record that is refused does not end the call. Its `ProduceResponse` has the reason in `status`.

A message has at most 4 MB, and is text.

**Rights.** Where the REST API asks for a token (`Surgewave:Security:RestApiAuth:Enabled`), the WebSocket is opened with
one in the `Authorization` header, and producing takes [the role](../security/rest-api.md) that
`POST /v3/topics/{topic}/records` takes. A
web page cannot set that header.

**Web pages.** A browser lets any page open a WebSocket to any address. A page of another origin than the broker's is
therefore refused with `403`, unless `Surgewave:Security:WebSocketOrigins` names its origin. This holds for every
WebSocket of the broker, those of plugins and GraphQL subscriptions too. Clients that are no browsers send no origin.

The gateway does the same for `/ws`; there, `Gateway:WebSocket:AllowedOrigins` names the further origins.

## WebSocket plugin

`/ws/produce/{topic}`, `/ws/consume/{topic}` and `/ws/subscribe` take and send keys and values as text or JSON. See
[WebSocket Protocol Plugin](../features/plugins/websocket.md).

For server-side integrations the gRPC API itself is usually a better fit; see [gRPC](grpc.md).
