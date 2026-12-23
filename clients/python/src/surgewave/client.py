"""The connection to a cluster: which broker a request belongs to, and the requests themselves."""

from __future__ import annotations

import asyncio
import logging
import ssl
from collections.abc import Awaitable, Callable, Collection, Mapping, Sequence
from dataclasses import dataclass, field
from types import TracebackType
from typing import Self

from ._connection import Address, Connection
from ._wire import OpCode, Reader, Writer
from .errors import BrokerError, ClosedError, ConnectionLostError, ErrorCode, RequestTimeoutError

log = logging.getLogger("surgewave")

ACKS_LEADER = 1
ACKS_ALL = -1

EARLIEST = -2
"""The timestamp that asks :meth:`Client.offset_for` for the oldest record there is."""
LATEST = -1
"""The timestamp that asks :meth:`Client.offset_for` for the offset the next record gets."""

_FIRST_BACKOFF = 0.05
_LONGEST_BACKOFF = 1.0
# The leader of a partition, or the coordinator of a group, is another broker, or is not there yet.
_MOVED = {
    ErrorCode.NOT_LEADER,
    ErrorCode.NOT_COORDINATOR,
    ErrorCode.COORDINATOR_NOT_AVAILABLE,
    ErrorCode.NOT_CONTROLLER,
}
# The leader of a partition that was made a moment ago has not heard of it yet.
_BEHIND = {ErrorCode.TOPIC_NOT_FOUND, ErrorCode.PARTITION_NOT_FOUND}


@dataclass(frozen=True, slots=True)
class Record:
    """A record that has been read."""

    topic: str
    partition: int
    offset: int
    timestamp: int
    """Milliseconds since 1970, UTC."""
    key: bytes | None
    value: bytes | None
    headers: Mapping[str, bytes | None] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class RecordToSend:
    """A record that is to be written."""

    value: bytes | None
    key: bytes | None = None
    headers: Mapping[str, bytes | None] | None = None
    timestamp: int | None = None
    """Milliseconds since 1970, UTC; without one the broker's time is taken."""


@dataclass(frozen=True, slots=True)
class Fetched:
    """What a partition had at an offset."""

    records: list[Record]
    high_watermark: int
    next_offset: int
    """Where to go on reading. It is beyond the last record where records are held back from the reader."""


@dataclass(frozen=True, slots=True)
class TopicMetadata:
    """A topic and who leads its partitions."""

    name: str
    leaders: tuple[int, ...]
    """The broker's id for each partition, -1 where there is no leader."""

    @property
    def partitions(self) -> int:
        return len(self.leaders)


@dataclass(frozen=True, slots=True)
class ClusterMetadata:
    """The brokers and topics of a cluster."""

    brokers: Mapping[int, Address]
    topics: Mapping[str, TopicMetadata]


class Client:
    """A client of a Surgewave cluster.

    It keeps one connection per broker, sends each request to the broker that leads the partition or coordinates the
    group, and follows when that changes. :class:`~surgewave.Producer` and :class:`~surgewave.Consumer` are built on it.

    :param bootstrap: ``host:port`` of one or several brokers, as a list or separated by commas. The others are found.
    :param tls: an :class:`ssl.SSLContext` for a listener with TLS.
    :param request_timeout: seconds a request may take, looking for its broker included.
    """

    def __init__(
        self,
        bootstrap: str | Sequence[str] = "localhost:9092",
        *,
        tls: ssl.SSLContext | None = None,
        connect_timeout: float = 10.0,
        request_timeout: float = 30.0,
    ) -> None:
        servers = bootstrap.split(",") if isinstance(bootstrap, str) else list(bootstrap)
        self._bootstrap = [_address(server.strip()) for server in servers if server.strip()]
        if not self._bootstrap:
            raise ValueError("no broker named")
        self._tls = tls
        self._connect_timeout = connect_timeout
        self._request_timeout = request_timeout
        self._connections: dict[Address, Connection] = {}
        self._connecting: dict[Address, asyncio.Lock] = {}
        self._metadata = ClusterMetadata({}, {})
        self._coordinators: dict[str, Address] = {}
        self._closed = False

    async def __aenter__(self) -> Self:
        await self.connect()
        return self

    async def __aexit__(
        self, kind: type[BaseException] | None, error: BaseException | None, trace: TracebackType | None
    ) -> None:
        await self.close()

    async def connect(self) -> None:
        """Connects to one of the brokers. Requests do this as well; it is of use to find out early."""
        await self._any()

    async def close(self) -> None:
        """Closes the connections; what waits for an answer fails."""
        self._closed = True
        connections = list(self._connections.values())
        self._connections.clear()
        for connection in connections:
            await connection.close()

    # Topics

    async def metadata(self, *topics: str) -> ClusterMetadata:
        """The brokers and the named topics, or all topics. A topic that does not exist is not in the answer."""
        request = Writer().int16(len(topics))
        for topic in topics:
            request.string(topic)
        attempts = self._attempts()
        async for _ in attempts:
            try:
                connection = await self._any()
                answer = await connection.request(OpCode.GET_METADATA, request.buffer, self._request_timeout)
                break
            except ConnectionLostError as error:
                attempts.failed(error)
        found = _read_metadata(Reader(answer))
        kept = {} if not topics else {n: t for n, t in self._metadata.topics.items() if n not in topics}
        self._metadata = ClusterMetadata(found.brokers, {**kept, **found.topics})
        return found

    async def create_topic(
        self, name: str, partitions: int = 1, replication_factor: int = 1, config: Mapping[str, str] | None = None
    ) -> None:
        """Creates a topic."""
        request = Writer().string(name).int32(partitions).int16(replication_factor).int16(len(config or {}))
        for key, value in (config or {}).items():
            request.string(key).string(value)
        await self._on_any(OpCode.CREATE_TOPIC, request)

    async def delete_topic(self, name: str) -> None:
        """Deletes a topic with its records."""
        await self._on_any(OpCode.DELETE_TOPIC, Writer().string(name))
        self._metadata = ClusterMetadata(
            self._metadata.brokers, {n: t for n, t in self._metadata.topics.items() if n != name}
        )

    async def partitions_of(self, topic: str) -> int:
        """How many partitions a topic has. A broker that creates topics on demand creates this one."""
        if (known := self._metadata.topics.get(topic)) or (known := (await self.metadata(topic)).topics.get(topic)):
            return known.partitions
        # The broker decides whether a topic nobody created is made here; asking for an offset has it do so.
        payload = Writer().string(topic).int32(0).int64(LATEST)
        await self._on_any(OpCode.LIST_OFFSETS, payload)
        if known := (await self.metadata(topic)).topics.get(topic):
            return known.partitions
        raise BrokerError(ErrorCode.TOPIC_NOT_FOUND, topic)

    # Records

    async def produce(
        self, topic: str, partition: int, records: Sequence[RecordToSend], *, acks: int = ACKS_ALL
    ) -> int:
        """Writes records to a partition, all of them or none, and returns the offset of the first.

        It is not sent again once a broker may have it: a connection that ends or a time that runs out before the
        answer leaves open whether the records are written.
        """
        if not records:
            raise ValueError("no records to write")
        request = Writer().string(topic).int32(partition).int32(len(records))
        for record in records:
            request.blob(record.key).blob(record.value).headers(record.headers)
        request.int16(acks)
        if any(record.timestamp is not None for record in records):
            for record in records:
                request.int64(-1 if record.timestamp is None else record.timestamp)
        answer = await self._on_leader(topic, partition, OpCode.PRODUCE, request, repeatable=False)
        return Reader(answer).int64()

    async def fetch(
        self,
        topic: str,
        partition: int,
        offset: int,
        *,
        max_bytes: int = 1024 * 1024,
        max_wait: float = 0.5,
        read_committed: bool = True,
    ) -> Fetched:
        """Reads from an offset. Where there is nothing yet, the broker waits up to ``max_wait`` seconds."""
        request = Writer().string(topic).int32(partition).int64(offset).int32(max_bytes)
        request.int32(int(max_wait * 1000)).int8(1 if read_committed else 0)
        answer = await self._on_leader(topic, partition, OpCode.FETCH, request, extra_time=max_wait)
        reader = Reader(answer)
        high_watermark = reader.int64()
        records = [
            Record(
                topic,
                partition,
                offset=reader.int64(),
                timestamp=reader.int64(),
                key=reader.blob(),
                value=reader.blob(),
                headers=reader.headers(),
            )
            for _ in range(reader.int32())
        ]
        next_offset = reader.int64()
        # The broker answers with whole batches, which may begin before the offset.
        return Fetched([r for r in records if r.offset >= offset], high_watermark, max(next_offset, offset))

    async def offset_for(self, topic: str, partition: int, timestamp: int) -> int:
        """The offset of the first record from a time on, or that of :data:`EARLIEST` or :data:`LATEST`."""
        request = Writer().string(topic).int32(partition).int64(timestamp)
        return Reader(await self._on_leader(topic, partition, OpCode.LIST_OFFSETS, request)).int64()

    # Groups

    async def commit_offset(
        self, group: str, topic: str, partition: int, offset: int, *, member: str = "", generation: int = -1
    ) -> None:
        """Says that a group goes on reading a partition from ``offset``."""
        request = Writer().string(group).string(member).int32(generation).string(topic).int32(partition).int64(offset)
        await self._on_coordinator(group, OpCode.COMMIT_OFFSET, request)

    async def committed_offset(self, group: str, topic: str, partition: int) -> int | None:
        """Where a group goes on reading a partition, or ``None`` where it has not committed."""
        request = Writer().string(group).string(topic).int32(partition)
        offset = (await self._on_coordinator(group, OpCode.FETCH_OFFSET, request)).int64()
        return None if offset < 0 else offset

    async def _on_coordinator(self, group: str, operation: OpCode, request: Writer, *, extra_time: float = 0) -> Reader:
        """Sends to the group's coordinator; the answer is read up to behind its error code."""

        async def coordinator() -> Address:
            if (known := self._coordinators.get(group)) is None:
                connection = await self._any()
                asked = Writer().string(group).int8(0).buffer
                answer = Reader(await connection.request(OpCode.FIND_COORDINATOR, asked, self._request_timeout))
                if code := answer.uint16():
                    raise BrokerError(code)
                answer.int32()
                known = self._coordinators[group] = Address(answer.string() or "", answer.int32())
            return known

        def read(answer: bytes) -> Reader:
            reader = Reader(answer)
            # The code is in the frame as well; older brokers have it here alone.
            if code := reader.uint16():
                raise BrokerError(code)
            return reader

        return await self._send(
            coordinator, lambda: self._coordinators.pop(group, None), operation, request, read, extra_time=extra_time
        )

    async def _on_leader(
        self,
        topic: str,
        partition: int,
        operation: OpCode,
        request: Writer,
        *,
        repeatable: bool = True,
        extra_time: float = 0,
    ) -> bytes:
        async def leader() -> Address:
            if (known := self._metadata.topics.get(topic)) is None:
                await self.partitions_of(topic)
                known = self._metadata.topics[topic]
            if not 0 <= partition < known.partitions:
                known = (await self.metadata(topic)).topics.get(topic, known)  # it may have been given more
                if not 0 <= partition < known.partitions:
                    raise BrokerError(ErrorCode.PARTITION_NOT_FOUND, f"{topic}-{partition}")
            if (address := self._metadata.brokers.get(known.leaders[partition])) is None:
                raise BrokerError(ErrorCode.NOT_LEADER, f"{topic}-{partition} has no leader")
            return address

        def forget() -> None:
            topics = {n: t for n, t in self._metadata.topics.items() if n != topic}
            self._metadata = ClusterMetadata(self._metadata.brokers, topics)

        return await self._send(
            leader,
            forget,
            operation,
            request,
            lambda answer: answer,
            repeatable=repeatable,
            extra_time=extra_time,
            behind=_BEHIND,
        )

    async def _send[T](
        self,
        find: Callable[[], Awaitable[Address]],
        forget: Callable[[], object],
        operation: OpCode,
        request: Writer,
        read: Callable[[bytes], T],
        *,
        repeatable: bool = True,
        extra_time: float = 0,
        behind: Collection[ErrorCode] = (),
    ) -> T:
        attempts = self._attempts(extra_time)
        async for remaining in attempts:
            sent = False
            try:
                connection = await self._to(await find())
                sent = True
                return read(await connection.request(operation, request.buffer, remaining))
            except BrokerError as error:
                if error.code not in _MOVED and not (sent and error.code in behind):
                    raise
                forget()
                attempts.failed(error)
            except ConnectionLostError as error:
                forget()
                if sent and not repeatable:
                    raise
                attempts.failed(error)
        raise AssertionError("the attempts end with an answer or an error")

    async def _on_any(self, operation: OpCode, request: Writer) -> bytes:
        attempts = self._attempts()
        async for remaining in attempts:
            try:
                return await (await self._any()).request(operation, request.buffer, remaining)
            except BrokerError as error:
                if error.code not in _MOVED:
                    raise
                attempts.failed(error)
        raise AssertionError("the attempts end with an answer or an error")

    # Connections

    def _attempts(self, extra_time: float = 0) -> _Attempts:
        return _Attempts(self._request_timeout + extra_time)

    async def _any(self) -> Connection:
        self._check_open()
        for connection in self._connections.values():
            if connection.usable:
                return connection
        failure: ConnectionLostError | None = None
        for address in dict.fromkeys([*self._metadata.brokers.values(), *self._bootstrap]):
            try:
                return await self._to(address)
            except ConnectionLostError as error:
                failure = error
        assert failure is not None
        raise failure

    async def _to(self, address: Address) -> Connection:
        async with self._connecting.setdefault(address, asyncio.Lock()):
            self._check_open()
            if (known := self._connections.get(address)) and known.usable:
                return known
            connection = await Connection.open(address, self._tls, self._connect_timeout)
            if self._closed:
                await connection.close()
            self._check_open()
            self._connections[address] = connection
            return connection

    def _check_open(self) -> None:
        if self._closed:
            raise ClosedError("the client is closed")


class _Attempts:
    """Goes on until the time is up, a little slower each time."""

    def __init__(self, seconds: float) -> None:
        self._loop = asyncio.get_running_loop()
        self._until = self._loop.time() + seconds
        self._seconds = seconds
        self._backoff = _FIRST_BACKOFF
        self._failure: Exception | None = None

    def __aiter__(self) -> Self:
        return self

    async def __anext__(self) -> float:
        remaining = self._until - self._loop.time()
        if self._failure is not None:
            if remaining <= self._backoff:
                raise RequestTimeoutError(f"no success within {self._seconds:g} s: {self._failure}") from self._failure
            await asyncio.sleep(self._backoff)
            remaining -= self._backoff
            self._backoff = min(self._backoff * 2, _LONGEST_BACKOFF)
        return remaining

    def failed(self, error: Exception) -> None:
        self._failure = error


def _address(server: str) -> Address:
    host, colon, port = server.rpartition(":")
    if not colon or server.endswith("]"):
        host, port = server, "9092"
    return Address(host.removeprefix("[").removesuffix("]"), int(port))


def _read_metadata(reader: Reader) -> ClusterMetadata:
    brokers = {reader.int32(): Address(reader.string() or "", reader.int32()) for _ in range(reader.int16())}
    topics = {}
    for _ in range(reader.int16()):
        reader.int16()  # the topic's error; one that does not exist is left out
        name = reader.string() or ""
        leaders = {}
        for _ in range(reader.int32()):
            reader.int16()  # the partition's error, which is that it has no leader
            partition = reader.int32()
            leaders[partition] = reader.int32()
        topics[name] = TopicMetadata(name, tuple(leaders[p] for p in sorted(leaders)))
    return ClusterMetadata(brokers, topics)
