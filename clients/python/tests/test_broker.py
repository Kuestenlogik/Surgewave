"""The client against running brokers."""

import asyncio
import contextlib
import os
import ssl

import pytest
from conftest import server

from surgewave import (
    ACKS_LEADER,
    EARLIEST,
    LATEST,
    BrokerError,
    Client,
    ClosedError,
    ConnectionLostError,
    Consumer,
    ErrorCode,
    Producer,
    RecordToSend,
    TopicPartition,
)
from surgewave._wire import partition_of


async def read(consumer: Consumer, count: int, within: float = 30) -> list:
    records: list = []
    async with asyncio.timeout(within):
        while len(records) < count:
            records += await consumer.poll()
    return records


async def test_a_record_comes_back_as_it_was_sent(client: Client, name: str) -> None:
    await client.create_topic(name, partitions=2)
    async with Producer(client) as producer:
        written = await producer.send(
            name, b"value", key=b"key", headers={"a": b"1", "empty": b""}, partition=1, timestamp=1_700_000_000_123
        )
        without = await producer.send(name, b"", partition=1)
    assert (written.topic, written.partition, written.offset) == (name, 1, 0)
    assert without.offset == 1

    fetched = await client.fetch(name, 1, 0)
    first, second = fetched.records
    assert (first.key, first.value, first.timestamp) == (b"key", b"value", 1_700_000_000_123)
    assert first.headers == {"a": b"1", "empty": b""}
    # The broker keeps no difference between a value that is empty and one that is not there.
    assert (second.key, second.value, second.headers) == (None, None, {})
    assert second.timestamp > 1_700_000_000_123
    assert (fetched.high_watermark, fetched.next_offset) == (2, 2)
    assert (await client.fetch(name, 0, 0, max_wait=0)).records == []


async def test_a_large_answer_comes_compressed_and_whole(client: Client, name: str) -> None:
    values = [f"{i}:".encode() + b"surgewave " * 2000 + os.urandom(64) for i in range(40)]
    await client.create_topic(name)
    async with Producer(client) as producer:
        await asyncio.gather(*(producer.send(name, value) for value in values))
    async with Consumer(client, name, start="earliest") as consumer:
        assert [r.value for r in await read(consumer, 40)] == values


async def test_sends_at_the_same_time_stay_in_order(client: Client, name: str) -> None:
    await client.create_topic(name, partitions=3)
    async with Producer(client, acks=ACKS_LEADER, max_batch_bytes=2000) as producer:
        written = await asyncio.gather(
            *(producer.send(name, str(i).encode(), key=f"k{i % 10}".encode()) for i in range(2000))
        )
    assert len({(w.partition, w.offset) for w in written}) == 2000
    assert all(w.partition == partition_of(f"k{i % 10}".encode(), 3) for i, w in enumerate(written))
    async with Consumer(client, name, start="earliest") as consumer:
        records = await read(consumer, 2000)
    for key in {r.key for r in records}:
        numbers = [int(r.value) for r in records if r.key == key]
        assert numbers == sorted(numbers)


async def test_a_topic_is_made_by_a_broker_that_makes_them(client: Client, name: str) -> None:
    async with Producer(client) as producer:
        partitions = [(await producer.send(name, b"x")).partition for _ in range(6)]
    assert sorted(partitions) == [0, 0, 1, 1, 2, 2]


async def test_the_offset_of_a_time_is_found(client: Client, name: str) -> None:
    await client.create_topic(name)
    for timestamp in (1_700_000_000_000, 1_700_000_001_000, 1_700_000_002_000):
        await client.produce(name, 0, [RecordToSend(b"x", timestamp=timestamp)])
    assert await client.offset_for(name, 0, EARLIEST) == 0
    assert await client.offset_for(name, 0, LATEST) == 3
    assert await client.offset_for(name, 0, 1_700_000_000_500) == 1


async def test_what_the_broker_refuses_is_said(client: Client, name: str) -> None:
    await client.create_topic(name, config={"max.message.bytes": "1000"})
    with pytest.raises(BrokerError):
        await client.create_topic(name)
    with pytest.raises(BrokerError) as refused:
        await client.fetch(name, 7, 0)
    assert refused.value.code == ErrorCode.PARTITION_NOT_FOUND

    # One record too large does not take those beside it down.
    async with Producer(client) as producer:
        small, large, another = await asyncio.gather(
            producer.send(name, b"small"),
            producer.send(name, b"x" * 5000),
            producer.send(name, b"another"),
            return_exceptions=True,
        )
    assert isinstance(large, BrokerError)
    assert large.code == ErrorCode.MESSAGE_TOO_LARGE
    assert (small.offset, another.offset) == (0, 1)

    await client.delete_topic(name)
    assert name not in (await client.metadata()).topics


async def test_a_group_divides_the_partitions_and_goes_on_where_it_was(client: Client, name: str) -> None:
    await client.create_topic(name, partitions=4)
    async with Producer(client) as producer:
        await asyncio.gather(*(producer.send(name, str(i).encode(), partition=i % 4) for i in range(40)))

        first = Consumer(client, name, group=name, start="earliest", session_timeout=10)
        assert len(await read(first, 40)) == 40
        assert len(first.assignment) == 4

        second = Consumer(client, name, group=name, start="earliest", session_timeout=10)
        joining = asyncio.create_task(second.poll(timeout=20))
        async with asyncio.timeout(30):
            while len(first.assignment) != 2:
                assert await first.poll(timeout=0.2) == []
            while len(second.assignment) != 2:  # noqa: ASYNC110
                await asyncio.sleep(0.05)
        assert first.assignment | second.assignment == {TopicPartition(name, p) for p in range(4)}
        assert not first.assignment & second.assignment

        await asyncio.gather(*(producer.send(name, f"new {i}".encode(), partition=i) for i in range(4)))
        records = [*await joining, *await read(first, 2)]
        async with asyncio.timeout(20):
            while len(records) < 4:
                records += await second.poll()
        assert sorted(r.value for r in records) == [f"new {i}".encode() for i in range(4)]

        await second.commit()
        await second.close()
        async with asyncio.timeout(30):
            while len(first.assignment) != 4:
                assert await first.poll(timeout=0.2) == []
        await first.close()

    assert [await client.committed_offset(name, name, p) for p in range(4)] == [11] * 4
    async with Consumer(client, name, group=name, start="earliest") as third:
        assert await third.poll(timeout=2) == []


async def test_a_record_that_was_not_processed_is_read_again(client: Client, name: str) -> None:
    await client.create_topic(name)
    for i in range(3):
        await client.produce(name, 0, [RecordToSend(str(i).encode())])
    async with Consumer(client, name, group=name, start="earliest") as consumer:
        async for record in consumer:
            if record.value == b"1":
                break  # it was not processed
    async with Consumer(client, name, group=name) as consumer:
        assert [r.value for r in await read(consumer, 2)] == [b"1", b"2"]


async def test_the_offsets_are_committed_while_it_reads(client: Client, name: str) -> None:
    await client.create_topic(name)
    await client.produce(name, 0, [RecordToSend(b"x")] * 5)
    async with Consumer(client, name, group=name, start="earliest", commit_interval=0.2) as consumer:
        assert len(await read(consumer, 5)) == 5
        assert await client.committed_offset(name, name, 0) is None
        await consumer.poll(timeout=1)
        assert await client.committed_offset(name, name, 0) == 5


async def test_partitions_can_be_named_and_positions_moved(client: Client, name: str) -> None:
    await client.create_topic(name, partitions=2)
    for i in range(5):
        await client.produce(name, 1, [RecordToSend(str(i).encode())])
    partition = TopicPartition(name, 1)
    async with Consumer(client) as consumer:
        await consumer.assign({partition: 3})
        assert [r.value for r in await read(consumer, 2)] == [b"3", b"4"]
        await consumer.seek(partition, 1)
        assert [r.value for r in await read(consumer, 4)] == [b"1", b"2", b"3", b"4"]


async def test_a_member_finds_a_topic_that_is_made_later(cluster: Client, name: str) -> None:
    async with Consumer(cluster, name, group=name, start="earliest", session_timeout=6) as consumer:
        assert await consumer.poll(timeout=0.5) == []
        await cluster.create_topic(name, partitions=2)
        await cluster.produce(name, 1, [RecordToSend(b"late")])
        assert [r.value for r in await read(consumer, 1)] == [b"late"]


async def test_requests_go_to_the_broker_they_belong_to(cluster: Client, name: str) -> None:
    await cluster.create_topic(name, partitions=6, replication_factor=3)
    async with Producer(cluster) as producer:
        await asyncio.gather(*(producer.send(name, str(i).encode(), partition=i % 6) for i in range(60)))
    leaders = (await cluster.metadata(name)).topics[name].leaders
    assert len(set(leaders)) > 1
    # A client that knows nothing but one broker, and is told the leader of another partition.
    async with (
        Client(server("SURGEWAVE_CLUSTER").split(",")[0]) as another,
        Consumer(another, name, group=name, start="earliest") as consumer,
    ):
        assert sorted(int(r.value) for r in await read(consumer, 60)) == list(range(60))
        await consumer.commit()
    assert [await cluster.committed_offset(name, name, p) for p in range(6)] == [10] * 6


async def test_a_topic_nobody_made_is_an_error_where_they_are_not_made(cluster: Client, name: str) -> None:
    async with Producer(cluster) as producer:
        with pytest.raises(BrokerError) as refused:
            await producer.send(name, b"x")
    assert refused.value.code == ErrorCode.TOPIC_NOT_FOUND


async def test_tls_with_a_certificate_that_is_trusted_and_one_that_is_not(name: str) -> None:
    address = server("SURGEWAVE_TLS")
    trusted = ssl.create_default_context(cafile=server("SURGEWAVE_TLS_CA"))
    async with Client(address, tls=trusted) as client:
        assert await client.produce(name, 0, [RecordToSend(b"x")]) == 0
    with pytest.raises(ConnectionLostError, match="certificate"):
        await Client(address, tls=ssl.create_default_context()).connect()


async def test_closing_ends_what_waits(client: Client, name: str) -> None:
    await client.create_topic(name)
    consumer = Consumer(client, name)
    waiting = asyncio.create_task(consumer.poll())
    await asyncio.sleep(0.3)
    await consumer.close()
    with pytest.raises(ClosedError):
        await waiting
    producer = Producer(client)
    await producer.close()
    with pytest.raises(ClosedError):
        await producer.send(name, b"x")


async def test_a_poll_that_is_given_up_does_not_leave_the_group_waiting(client: Client, name: str) -> None:
    await client.create_topic(name, partitions=2)
    await client.produce(name, 0, [RecordToSend(b"x")])
    async with Consumer(client, name, group=name, start="earliest") as consumer:
        records: list = []
        while not consumer.assignment:
            with contextlib.suppress(TimeoutError):
                async with asyncio.timeout(0.001):
                    records += await consumer.poll()
        records += await read(consumer, 1 - len(records), within=10)
        assert [r.value for r in records] == [b"x"]
