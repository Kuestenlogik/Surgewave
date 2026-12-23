"""Writes lines of standard input to a topic, or the records of a topic to standard output.

    echo "4711<TAB>new" | python examples/pipe.py produce orders
    python examples/pipe.py consume orders billing

The broker is that of the environment variable ``SURGEWAVE_BOOTSTRAP``, or localhost:9092.
"""

import asyncio
import os
import sys

from surgewave import Client, Consumer, Producer


async def produce(client: Client, topic: str) -> None:
    async with Producer(client) as producer:
        sent = []
        while line := await asyncio.to_thread(sys.stdin.readline):
            key, _, value = line.rstrip("\n").partition("\t")
            sent.append(await producer.enqueue(topic, value.encode(), key=key.encode()))
        for written in await asyncio.gather(*sent):
            print(written.partition, written.offset)


async def consume(client: Client, topic: str, group: str) -> None:
    async with Consumer(client, topic, group=group, start="earliest") as consumer:
        async for record in consumer:
            key, value = (record.key or b"").decode(), (record.value or b"").decode()
            print(record.partition, record.offset, key, value, sep="\t", flush=True)


async def main() -> None:
    async with Client(os.environ.get("SURGEWAVE_BOOTSTRAP", "localhost:9092")) as client:
        match sys.argv[1:]:
            case ["produce", topic]:
                await produce(client, topic)
            case ["consume", topic, group]:
                await consume(client, topic, group)
            case _:
                sys.exit("usage: pipe.py produce <topic> | consume <topic> <group>")


if __name__ == "__main__":
    asyncio.run(main())
