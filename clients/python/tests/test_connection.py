"""What a broker does that a running one does not do on demand."""

import asyncio
import struct
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager

import pytest

from surgewave import BrokerError, Client, ConnectionLostError, RecordToSend, RequestTimeoutError
from surgewave._wire import OpCode, Writer

GREETING = struct.pack(">BBIHHi", 0, 0, 0, 1, 0, 5) + bytes([1, 0, 1, 0, 0])

type Answer = Callable[[int, int, int, bytes], Awaitable[bytes | None]]


@asynccontextmanager
async def broker(answer: Answer) -> AsyncIterator[tuple[int, list[int]]]:
    """A broker that answers a request with what ``answer`` returns, and hangs up on ``None``.

    It is told the broker's port and the request's id, operation and payload.
    """
    seen: list[int] = []
    writers = []

    async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        writers.append(writer)
        try:
            assert await reader.readexactly(5) == b"SRWV\x01"
            writer.write(GREETING)
            while True:
                _, _, request, operation, length = struct.unpack(">BBIHi", await reader.readexactly(12))
                seen.append(operation)
                frame = await answer(port, request, operation, await reader.readexactly(length))
                if frame is None:
                    break
                writer.write(frame)
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            writer.close()

    listening = await asyncio.start_server(serve, "127.0.0.1", 0)
    port = listening.sockets[0].getsockname()[1]
    try:
        yield port, seen
    finally:
        listening.close()
        for writer in writers:
            writer.close()


def frame(request: int, operation: int, payload: bytes | bytearray, code: int = 0) -> bytes:
    return struct.pack(">BBIHHi", 0, 0, request, operation, code, len(payload)) + payload


def one_topic(port: int, leader: int = 0) -> bytearray:
    writer = Writer().int16(1).int32(0).string("127.0.0.1").int32(port)
    return writer.int16(1).int16(0).string("t").int32(1).int16(0).int32(0).int32(leader).buffer


async def test_a_record_a_broker_may_have_is_not_sent_again() -> None:

    async def answer(port: int, request: int, operation: int, payload: bytes) -> bytes | None:
        return frame(request, operation, one_topic(port)) if operation == OpCode.GET_METADATA else None

    async with broker(answer) as (port, seen), Client(f"127.0.0.1:{port}") as client:
        with pytest.raises(ConnectionLostError):
            await client.produce("t", 0, [RecordToSend(b"x")])
        assert seen.count(OpCode.PRODUCE) == 1


async def test_a_read_goes_on_with_a_new_connection() -> None:
    times = 0

    async def answer(port: int, request: int, operation: int, payload: bytes) -> bytes | None:
        nonlocal times
        if operation == OpCode.GET_METADATA:
            return frame(request, operation, one_topic(port))
        times += 1
        return None if times == 1 else frame(request, operation, Writer().int64(5).int32(0).int64(5).buffer)

    async with broker(answer) as (port, _), Client(f"127.0.0.1:{port}") as client:
        assert (await client.fetch("t", 0, 5)).next_offset == 5
        assert times == 2


async def test_a_partition_without_a_leader_is_waited_for() -> None:
    asked = 0

    async def answer(port: int, request: int, operation: int, payload: bytes) -> bytes | None:
        nonlocal asked
        if operation == OpCode.GET_METADATA:
            asked += 1
            return frame(request, operation, one_topic(port, leader=-1 if asked == 1 else 0))
        if asked == 2:
            return frame(request, operation, b"", code=5)  # it has just stopped being the leader
        if asked == 3:
            return frame(request, operation, b"", code=3)  # it is the leader, and has not heard of the topic yet
        return frame(request, operation, Writer().int64(7).int32(1).buffer)

    async with broker(answer) as (port, _), Client(f"127.0.0.1:{port}") as client:
        assert await client.produce("t", 0, [RecordToSend(b"x")]) == 7
        assert asked == 4


async def test_an_error_carries_the_brokers_words() -> None:
    async def answer(port: int, request: int, operation: int, payload: bytes) -> bytes | None:
        return frame(request, 0xFF00, Writer().string("no such thing").buffer, code=50)

    async with broker(answer) as (port, _), Client(f"127.0.0.1:{port}") as client:
        with pytest.raises(BrokerError, match="INVALID_CONFIG: no such thing"):
            await client.create_topic("t")


async def test_a_broker_that_is_silent_is_not_waited_for_for_ever() -> None:
    async def answer(port: int, request: int, operation: int, payload: bytes) -> bytes | None:
        await asyncio.sleep(60)
        return None

    async with broker(answer) as (port, _), Client(f"127.0.0.1:{port}", request_timeout=0.2) as client:
        with pytest.raises(RequestTimeoutError):
            await client.metadata()


async def test_something_else_that_listens_is_no_broker() -> None:
    async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        writer.write(b"HTTP/1.1 400 Bad Request\r\n\r\n")
        writer.close()

    async with await asyncio.start_server(serve, "127.0.0.1", 0) as listening:
        with pytest.raises(ConnectionLostError, match="cannot connect"):
            await Client(f"127.0.0.1:{listening.sockets[0].getsockname()[1]}").connect()


async def test_nobody_listens() -> None:
    with pytest.raises(ConnectionLostError, match=r"cannot connect to 127\.0\.0\.1:1:"):
        await Client("127.0.0.1:1").connect()
