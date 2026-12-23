"""Reads records, alone or as a member of a consumer group."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections import deque
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from types import TracebackType
from typing import Literal, NamedTuple, Self

from ._group import Group
from .client import EARLIEST, LATEST, Client, Record
from .errors import BrokerError, ClosedError, ConnectionLostError, RequestTimeoutError

log = logging.getLogger("surgewave")

# A broker carries out so many waiting requests of a connection at a time; one more would hold up what is behind it.
_WAITING_FETCHES = 32
_LONGEST_PAUSE = 5.0


class TopicPartition(NamedTuple):
    """A partition of a topic."""

    topic: str
    partition: int


@dataclass(slots=True)
class _Source:
    """A partition that is read ahead of the caller."""

    position: int
    records: deque[Record] = field(default_factory=deque)
    waiting_bytes: int = 0
    taken: asyncio.Event = field(default_factory=asyncio.Event)
    reading: asyncio.Task[None] | None = None


class Consumer:
    """Reads records from topics.

    With a ``group`` the partitions of the topics are divided among the group's members, and the group remembers how
    far it has read. Without one, every partition of the topics is read, from where ``start`` says.

    ``async for record in consumer`` hands out one record at a time, :meth:`poll` several. A record counts as processed
    when the next one is asked for; what is processed is committed every ``commit_interval`` seconds, when partitions
    go to another member, and by :meth:`close`. A record that was handed out and not processed when the consumer ended
    is therefore read again: every record is processed at least once.

    :param client: a :class:`Client`, which stays open when the consumer is closed.
    :param topics: the topics to read. :meth:`assign` names single partitions instead.
    :param group: the consumer group to be a member of.
    :param start: where to begin a partition the group has not committed an offset for.
    :param commit_interval: seconds between two commits; ``None`` leaves committing to :meth:`commit`.
    :param read_committed: whether records of transactions that are not committed are held back.
    :param session_timeout: seconds after which the group gives a silent member's partitions to others.
    :param rebalance_timeout: seconds the other members have to join again when the group changes. A caller that takes
        longer than this for the records of one :meth:`poll` may lose its partitions meanwhile.
    """

    def __init__(
        self,
        client: Client,
        topics: str | Iterable[str] = (),
        *,
        group: str | None = None,
        start: Literal["earliest", "latest"] = "latest",
        commit_interval: float | None = 5.0,
        read_committed: bool = True,
        max_fetch_bytes: int = 1024 * 1024,
        session_timeout: float = 30.0,
        rebalance_timeout: float = 60.0,
        client_id: str = "surgewave-python",
    ) -> None:
        self._client = client
        self._topics = [topics] if isinstance(topics, str) else list(topics)
        self._start = {"earliest": EARLIEST, "latest": LATEST}[start]
        self._commit_interval = commit_interval
        self._read_committed = read_committed
        self._max_fetch_bytes = max_fetch_bytes
        self._group_id = group
        self._something_new = asyncio.Event()
        self._group = (
            Group(client, group, self._topics, client_id, session_timeout, rebalance_timeout, self._something_new.set)
            if group is not None and self._topics
            else None
        )
        self._sources: dict[TopicPartition, _Source] = {}
        self._handed_out: dict[TopicPartition, int] = {}
        self._processed: dict[TopicPartition, int] = {}
        self._failure: Exception | None = None
        self._waiting_fetches = asyncio.Semaphore(_WAITING_FETCHES)
        self._commits_at = 0.0
        self._started = False
        self._joining: asyncio.Task[dict[TopicPartition, int]] | None = None
        self._closed = False

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self, kind: type[BaseException] | None, error: BaseException | None, trace: TracebackType | None
    ) -> None:
        await self.close()

    def __aiter__(self) -> Self:
        return self

    async def __anext__(self) -> Record:
        try:
            while not (records := await self.poll(1)):
                pass
        except ClosedError:
            if not self._closed:
                raise  # it is the client that is closed
            raise StopAsyncIteration from None
        return records[0]

    @property
    def assignment(self) -> frozenset[TopicPartition]:
        """The partitions this consumer reads at the moment."""
        return frozenset(self._sources)

    async def assign(self, partitions: Mapping[TopicPartition, int | None] | Sequence[TopicPartition]) -> None:
        """Reads exactly these partitions, each from the given offset, or else from where the group or ``start`` says.

        It takes the place of ``topics``: the partitions are not divided among the members of a group.
        """
        if self._topics:
            raise ValueError("a consumer reads topics or the partitions it is assigned, not both")
        given = partitions if isinstance(partitions, Mapping) else dict.fromkeys(partitions)
        self._started = True
        await self._stop_reading()
        await self._read({TopicPartition(*partition): offset for partition, offset in given.items()})

    async def seek(self, partition: TopicPartition, offset: int) -> None:
        """Goes on reading a partition at another offset."""
        if partition not in self._sources:
            raise ValueError(f"{partition.topic}-{partition.partition} is not assigned to this consumer")
        await self._stop_reading([partition])
        self._handed_out.pop(partition, None)
        self._processed.pop(partition, None)
        await self._read({partition: offset})

    async def poll(self, max_records: int = 500, timeout: float | None = None) -> list[Record]:
        """Waits for records and returns those there are, none after ``timeout`` seconds.

        Asking says that the records handed out before are processed. Where the group has changed, this joins it again
        first, which takes as long as the other members take and is not bounded by ``timeout``.
        """
        self._check_open()
        self._processed.update(self._handed_out)
        self._handed_out.clear()
        loop = asyncio.get_running_loop()
        until = None if timeout is None else loop.time() + timeout
        while True:
            await self._be_a_member()
            await self._commit_now_and_then()
            if records := self._take(max_records):
                return records
            if self._failure is not None:
                failure, self._failure = self._failure, None
                raise failure
            self._something_new.clear()
            wait = None if until is None else max(0.0, until - loop.time())
            if self._commit_interval is not None and self._processed:
                due = max(0.0, self._commits_at - loop.time())
                wait = due if wait is None else min(wait, due)
            with contextlib.suppress(TimeoutError):
                async with asyncio.timeout(wait):
                    await self._something_new.wait()
            self._check_open()
            if until is not None and loop.time() >= until and not any(s.records for s in self._sources.values()):
                return []

    async def commit(self) -> None:
        """Commits everything handed out so far, the latest records included."""
        self._processed.update(self._handed_out)
        self._handed_out.clear()
        await self._commit()

    async def close(self) -> None:
        """Commits what is processed, leaves the group and stops reading."""
        if self._closed:
            return
        self._closed = True
        self._something_new.set()
        await self._stop_reading()
        if self._joining is not None:
            self._joining.cancel()
            await asyncio.gather(self._joining, return_exceptions=True)
        try:
            if self._commit_interval is not None:
                await self._commit()
        finally:
            if self._group is not None:
                await self._group.leave()

    def _check_open(self) -> None:
        if self._closed:
            raise ClosedError("the consumer is closed")

    # Which partitions

    async def _be_a_member(self) -> None:
        if self._group is None:
            if not self._started:
                if not self._topics:
                    raise ValueError("a consumer without topics needs partitions: call assign first")
                await self._read(
                    {
                        TopicPartition(topic, partition): None
                        for topic in self._topics
                        for partition in range(await self._client.partitions_of(topic))
                    }
                )
                self._started = True
            return
        if not self._group.has_to_join:
            return
        # The records handed out are processed, since the caller asks for more: whoever gets the partition next goes on
        # behind them.
        if self._joining is None:
            await self._stop_reading()
            if self._commit_interval is not None:
                with contextlib.suppress(BrokerError, ConnectionLostError, RequestTimeoutError):
                    await self._commit()
            self._processed.clear()  # what is not committed by now is read again, maybe by somebody else
            self._joining = asyncio.create_task(self._join(self._group), name=f"surgewave-join-{self._group_id}")
        # A poll that is given up in the middle of this does not end it: the group would wait for a member that has
        # joined and does not know it. The next poll goes on with it.
        await asyncio.wait([self._joining])
        joined, self._joining = self._joining, None
        self._begin(joined.result())
        self._group.has_to_join = False

    async def _join(self, group: Group) -> dict[TopicPartition, int]:
        return await self._positions({TopicPartition(*partition): None for partition in await group.join()})

    async def _read(self, partitions: Mapping[TopicPartition, int | None]) -> None:
        self._begin(await self._positions(partitions))

    async def _positions(self, partitions: Mapping[TopicPartition, int | None]) -> dict[TopicPartition, int]:
        positions = await asyncio.gather(*(self._position(p, offset) for p, offset in partitions.items()))
        return dict(zip(partitions, positions, strict=True))

    def _begin(self, positions: Mapping[TopicPartition, int]) -> None:
        for partition, position in positions.items():
            source = self._sources[partition] = _Source(position)
            source.reading = asyncio.create_task(
                self._read_ahead(partition, source), name=f"surgewave-fetch-{partition.topic}-{partition.partition}"
            )

    async def _position(self, partition: TopicPartition, offset: int | None) -> int:
        if offset is None and self._group_id is not None:
            offset = await self._client.committed_offset(self._group_id, *partition)
        return await self._client.offset_for(*partition, self._start) if offset is None else offset

    async def _stop_reading(self, partitions: Iterable[TopicPartition] | None = None) -> None:
        stopped = [self._sources.pop(p) for p in (list(self._sources) if partitions is None else partitions)]
        reading = [source.reading for source in stopped if source.reading is not None]
        for task in reading:
            task.cancel()
        await asyncio.gather(*reading, return_exceptions=True)

    # What they have

    async def _read_ahead(self, partition: TopicPartition, source: _Source) -> None:
        pause = 0.05
        while True:
            # The next records are there when these are used up; more than that would only take memory.
            while source.waiting_bytes >= self._max_fetch_bytes:
                source.taken.clear()
                await source.taken.wait()
            try:
                async with self._waiting_fetches:
                    fetched = await self._client.fetch(
                        *partition,
                        source.position,
                        max_bytes=self._max_fetch_bytes,
                        read_committed=self._read_committed,
                    )
            except (ConnectionLostError, RequestTimeoutError) as error:
                log.warning("%s-%d is not read at the moment: %s", *partition, error)
                await asyncio.sleep(pause)
                pause = min(pause * 2, _LONGEST_PAUSE)
                continue
            except Exception as error:
                self._failure = error
                self._something_new.set()
                return
            pause = 0.05
            source.position = fetched.next_offset
            if fetched.records:
                source.records.extend(fetched.records)
                source.waiting_bytes += sum(_size(record) for record in fetched.records)
                self._something_new.set()

    def _take(self, max_records: int) -> list[Record]:
        taken: list[Record] = []
        for partition, source in list(self._sources.items()):
            if not source.records:
                continue
            while source.records and len(taken) < max_records:
                record = source.records.popleft()
                source.waiting_bytes -= _size(record)
                taken.append(record)
                self._handed_out[partition] = record.offset + 1
            source.taken.set()
            # The next call begins with another partition, so that a busy one does not keep the others waiting.
            self._sources[partition] = self._sources.pop(partition)
            if len(taken) == max_records:
                break
        return taken

    # How far

    async def _commit_now_and_then(self) -> None:
        if self._commit_interval is None or not self._processed:
            return
        now = asyncio.get_running_loop().time()
        if self._commits_at == 0.0:
            self._commits_at = now + self._commit_interval
        elif now >= self._commits_at:
            self._commits_at = now + self._commit_interval
            try:
                await self._commit()
            except (BrokerError, ConnectionLostError, RequestTimeoutError) as error:
                log.warning("the offsets of group %s are not committed, tried again later: %s", self._group_id, error)

    async def _commit(self) -> None:
        if self._group_id is None:
            self._processed.clear()
            return
        member, generation = (self._group.member, self._group.generation) if self._group else ("", -1)
        for partition, offset in list(self._processed.items()):
            await self._client.commit_offset(self._group_id, *partition, offset, member=member, generation=generation)
            if self._processed.get(partition) == offset:
                del self._processed[partition]


def _size(record: Record) -> int:
    return 64 + len(record.key or b"") + len(record.value or b"")
