# Python Client

An asyncio client that speaks the [native protocol](../transport/native-protocol.md). It has no dependencies; with the
`lz4` package installed, large answers of a broker are decompressed faster.

The client is young: its version is 0.1, it is not on PyPI yet, and its API may change.

## Install

Python 3.12 or later.

```bash
pip install "surgewave-client @ git+https://github.com/Kuestenlogik/Surgewave#subdirectory=clients/python"
```

## Produce

```python
from surgewave import Client, Producer

async with Client("localhost:9092") as client, Producer(client) as producer:
    written = await producer.send("orders", b"new", key=b"4711", headers={"source": b"shop"})
    print(written.partition, written.offset)
```

- `send` returns once the record is written. With `acks=ACKS_ALL`, the default, that is once every in-sync replica has
  it; with `ACKS_LEADER` once the leader has it.
- `enqueue` hands a record over and returns a future, so that the next record need not wait. `flush` waits for all.
- Records for the same partition keep their order. While a request for a partition is under way, the next records for
  it gather and go together in the one after it.
- The key decides about the partition, with the hash of Kafka's Java client. Records without a key take turns.

## Consume

```python
from surgewave import Client, Consumer

async with (
    Client("localhost:9092") as client,
    Consumer(client, "orders", group="billing", start="earliest") as consumer,
):
    async for record in consumer:
        print(record.key, record.value)
```

`poll(max_records, timeout)` returns several records at a time. Without a `group` every partition is read; `assign` and
`seek` name partitions and offsets.

How a group divides the partitions and what is committed when is said in
[Clients for other languages](native-clients.md#consumer-groups).

## Topics and offsets

`Client` has `create_topic`, `delete_topic`, `metadata`, `offset_for`, `commit_offset` and `committed_offset`, and with
`produce` and `fetch` the requests the producer and the consumer are made of.

## TLS

```python
import ssl

client = Client("broker:9093", tls=ssl.create_default_context(cafile="ca.pem"))
```

## Errors

The errors are `BrokerError` with the broker's `code`, `ConnectionLostError`, `RequestTimeoutError` and `ClosedError`,
all of them a `SurgewaveError`. What they mean for a record that was being sent is said in
[Clients for other languages](native-clients.md#failures).

## Next steps

- [Clients for other languages](native-clients.md): what the Python, Go and Rust clients have in common
- [An example program](https://github.com/Kuestenlogik/Surgewave/blob/main/clients/python/examples/pipe.py)
