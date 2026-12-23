"""Writes records, those that wait for the same partition together."""

from __future__ import annotations

import asyncio
from collections import deque
from collections.abc import Mapping
from dataclasses import dataclass, field
from types import TracebackType
from typing import Self

from ._wire import partition_of
from .client import ACKS_ALL, Client, RecordToSend
from .errors import BrokerError, ClosedError, ErrorCode

# Refused as a whole because of one of its records, with none of them written.
_ONE_RECORDS_FAULT = {ErrorCode.MESSAGE_TOO_LARGE, ErrorCode.INVALID_RECORD}


@dataclass(frozen=True, slots=True)
class RecordMetadata:
    """Where a record has been written."""

    topic: str
    partition: int
    offset: int


@dataclass(slots=True)
class _Waiting:
    record: RecordToSend
    size: int
    written: asyncio.Future[RecordMetadata]


@dataclass(slots=True)
class _Lane:
    """The records that wait for a partition. One request at a time keeps them in order."""

    topic: str
    partition: int
    waiting: deque[_Waiting] = field(default_factory=deque)
    sending: asyncio.Task[None] | None = None


class Producer:
    """Writes records to topics.

    Records for the same partition are written in the order they are sent. While a request for a partition is under way,
    the next records for it gather and go together in the one after it, so that many sends at a time are cheap without
    a delay for a single one.

    :param client: a :class:`Client`, which stays open when the producer is closed.
    :param acks: :data:`ACKS_ALL` answers once every in-sync replica has the record, :data:`ACKS_LEADER` once its
        leader has.
    :param max_batch_bytes: how much goes into one request; a larger record goes alone.
    :param max_waiting_bytes: how much may wait before :meth:`send` waits too.
    """

    def __init__(
        self,
        client: Client,
        *,
        acks: int = ACKS_ALL,
        max_batch_bytes: int = 1024 * 1024,
        max_waiting_bytes: int = 32 * 1024 * 1024,
    ) -> None:
        self._client = client
        self._acks = acks
        self._max_batch_bytes = max_batch_bytes
        self._max_waiting_bytes = max_waiting_bytes
        self._waiting_bytes = 0
        self._room = asyncio.Condition()
        self._lanes: dict[tuple[str, int], _Lane] = {}
        self._turn: dict[str, int] = {}
        self._closed = False

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self, kind: type[BaseException] | None, error: BaseException | None, trace: TracebackType | None
    ) -> None:
        await self.close()

    async def send(
        self,
        topic: str,
        value: bytes | None,
        *,
        key: bytes | None = None,
        headers: Mapping[str, bytes | None] | None = None,
        partition: int | None = None,
        timestamp: int | None = None,
    ) -> RecordMetadata:
        """Writes a record and returns where it is.

        Without a ``partition`` the key decides, as in Kafka's clients; records without a key take turns.
        """
        return await (
            await self.enqueue(topic, value, key=key, headers=headers, partition=partition, timestamp=timestamp)
        )

    async def enqueue(
        self,
        topic: str,
        value: bytes | None,
        *,
        key: bytes | None = None,
        headers: Mapping[str, bytes | None] | None = None,
        partition: int | None = None,
        timestamp: int | None = None,
    ) -> asyncio.Future[RecordMetadata]:
        """Hands a record over and returns a future for where it is written, so that the next one need not wait."""
        if partition is None:
            count = await self._client.partitions_of(topic)
            if key:
                partition = partition_of(key, count)
            else:
                partition = self._turn[topic] = (self._turn.get(topic, -1) + 1) % count
        record = RecordToSend(value, key, headers, timestamp)
        size = 32 + len(key or b"") + len(value or b"")
        size += sum(8 + len(k) + len(v or b"") for k, v in (headers or {}).items())

        async with self._room:
            await self._room.wait_for(
                lambda: self._closed or not self._waiting_bytes or self._waiting_bytes + size <= self._max_waiting_bytes
            )
            if self._closed:
                raise ClosedError("the producer is closed")
            self._waiting_bytes += size
        written: asyncio.Future[RecordMetadata] = asyncio.get_running_loop().create_future()
        lane = self._lanes.setdefault((topic, partition), _Lane(topic, partition))
        lane.waiting.append(_Waiting(record, size, written))
        if lane.sending is None:
            lane.sending = asyncio.create_task(self._send_all(lane), name=f"surgewave-produce-{topic}-{partition}")
        return written

    async def flush(self) -> None:
        """Waits until everything handed over so far is written or has failed."""
        while sending := [lane.sending for lane in self._lanes.values() if lane.sending is not None]:
            await asyncio.wait(sending)

    async def close(self) -> None:
        """Writes what waits, and takes nothing more."""
        async with self._room:
            self._closed = True
            self._room.notify_all()
        await self.flush()

    async def _send_all(self, lane: _Lane) -> None:
        batch: list[_Waiting] = []
        try:
            await asyncio.sleep(0)  # what is sent in the same breath goes together
            while lane.waiting:
                batch = [lane.waiting.popleft()]
                size = batch[0].size
                while lane.waiting and size + lane.waiting[0].size <= self._max_batch_bytes:
                    size += lane.waiting[0].size
                    batch.append(lane.waiting.popleft())
                await self._send(lane, batch)
                async with self._room:
                    self._waiting_bytes -= size
                    self._room.notify_all()
                batch = []
        finally:
            lane.sending = None
            for one in [*batch, *lane.waiting]:  # only where this was cancelled
                one.written.cancel()

    async def _send(self, lane: _Lane, batch: list[_Waiting]) -> None:
        try:
            first = await self._client.produce(
                lane.topic, lane.partition, [one.record for one in batch], acks=self._acks
            )
        except BrokerError as error:
            if len(batch) > 1 and error.code in _ONE_RECORDS_FAULT:
                for one in batch:
                    await self._send(lane, [one])
                return
            _fail(batch, error)
        except Exception as error:
            _fail(batch, error)
        else:
            for offset, one in enumerate(batch, first):
                if not one.written.done():
                    one.written.set_result(RecordMetadata(lane.topic, lane.partition, offset))


def _fail(batch: list[_Waiting], error: Exception) -> None:
    for one in batch:
        if not one.written.done():
            one.written.set_exception(error)
