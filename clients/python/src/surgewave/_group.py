"""Membership of a consumer group: joining, dividing the partitions, and staying in it."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Callable, Mapping, Sequence

from ._wire import OpCode, Reader, Writer
from .client import Client
from .errors import BrokerError, ConnectionLostError, ErrorCode, RequestTimeoutError

log = logging.getLogger("surgewave")

type Partition = tuple[str, int]

_NOT_A_MEMBER = {ErrorCode.UNKNOWN_MEMBER_ID, ErrorCode.GROUP_NOT_FOUND}
_ANOTHER_ROUND = {ErrorCode.REBALANCE_IN_PROGRESS, ErrorCode.ILLEGAL_GENERATION}
# How often the leader looks whether the topics have other partitions than it has divided.
_LOOKS_FOR_PARTITIONS = 30.0


class Group:
    """This consumer's place in its group."""

    def __init__(
        self,
        client: Client,
        group: str,
        topics: Sequence[str],
        client_id: str,
        session_timeout: float,
        rebalance_timeout: float,
        changed: Callable[[], None],
    ) -> None:
        self._client = client
        self._group = group
        self._topics = topics
        self._client_id = client_id
        self._session_timeout = session_timeout
        self._rebalance_timeout = rebalance_timeout
        self._changed = changed
        self._heartbeats: asyncio.Task[None] | None = None
        self._divided: dict[str, int] | None = None
        self.member = ""
        self.generation = -1
        self.has_to_join = True

    async def join(self) -> list[Partition]:
        """Becomes a member, or joins the next round, and returns the partitions that fall to this member.

        It has to be called again until ``has_to_join`` is reset, which is for whoever has begun to read them.
        """
        await self._stop_heartbeats()
        while True:
            try:
                assigned = await self._join_once()
            except BrokerError as error:
                if error.code in _NOT_A_MEMBER and self.member:
                    self.member = ""
                elif error.code not in _ANOTHER_ROUND:
                    raise
            else:
                self._heartbeats = asyncio.create_task(self._stay(), name=f"surgewave-group-{self._group}")
                return assigned

    async def leave(self) -> None:
        """Leaves the group, whose other members then get the partitions at once."""
        await self._stop_heartbeats()
        if self.member:
            request = Writer().string(self._group).string(self.member)
            with contextlib.suppress(BrokerError, ConnectionLostError, RequestTimeoutError):
                await self._client._on_coordinator(self._group, OpCode.LEAVE_GROUP, request)
            self.member = ""

    async def _join_once(self) -> list[Partition]:
        subscription = write_subscription(self._topics)
        request = Writer().string(self._group).string(self.member or None).string(None).string(self._client_id)
        request.string("consumer").int32(int(self._session_timeout * 1000)).int32(int(self._rebalance_timeout * 1000))
        # The two names the .NET client offers too: members of one group need one in common.
        request.int16(2).string("range").blob(subscription).string("roundrobin").blob(subscription)
        answer = await self._client._on_coordinator(
            self._group, OpCode.JOIN_GROUP, request, extra_time=self._rebalance_timeout
        )
        self.generation = answer.int32()
        answer.string()  # the protocol; the leader divides, whichever it is
        leader = answer.string()
        self.member = answer.string() or ""
        members = {}
        for _ in range(answer.int16()):
            member = answer.string() or ""
            answer.string()  # its static id
            members[member] = read_subscription(answer.blob() or b"")

        self._divided = None
        shares: Mapping[str, list[Partition]] = {}
        if leader == self.member:
            self._divided = await self._partition_counts({topic for topics in members.values() for topic in topics})
            shares = divide(members, self._divided)
        request = Writer().string(self._group).string(self.member).int32(self.generation).int16(len(shares))
        for member, share in shares.items():
            request.string(member).blob(write_assignment(share))
        answer = await self._client._on_coordinator(
            self._group, OpCode.SYNC_GROUP, request, extra_time=self._rebalance_timeout
        )
        return read_assignment(answer.blob() or b"")

    async def _partition_counts(self, topics: set[str]) -> dict[str, int]:
        found = await self._client.metadata(*sorted(topics))
        return {topic: found.topics[topic].partitions if topic in found.topics else 0 for topic in topics}

    async def _stay(self) -> None:
        interval = self._session_timeout / 10
        looks_at = asyncio.get_running_loop().time() + _LOOKS_FOR_PARTITIONS
        request = Writer().string(self._group).string(self.member).int32(self.generation)
        while True:
            await asyncio.sleep(interval)
            try:
                await self._client._on_coordinator(self._group, OpCode.HEARTBEAT, request)
                now = asyncio.get_running_loop().time()
                if self._divided is not None and (0 in self._divided.values() or now >= looks_at):
                    looks_at = now + _LOOKS_FOR_PARTITIONS
                    if await self._partition_counts(set(self._divided)) != self._divided:
                        break
            except BrokerError as error:
                if error.code in _NOT_A_MEMBER:
                    self.member = ""
                    break
                if error.code in _ANOTHER_ROUND:
                    break
                log.warning("group %s refused a heartbeat: %s", self._group, error)
            except (ConnectionLostError, RequestTimeoutError) as error:
                log.warning("a heartbeat to group %s did not get through: %s", self._group, error)
        self.has_to_join = True
        self._changed()

    async def _stop_heartbeats(self) -> None:
        if self._heartbeats is not None:
            self._heartbeats.cancel()
            await asyncio.gather(self._heartbeats, return_exceptions=True)
            self._heartbeats = None


def divide(members: Mapping[str, Sequence[str]], partitions: Mapping[str, int]) -> dict[str, list[Partition]]:
    """Deals the partitions of each topic out to the members that subscribe to it, one after the other."""
    shares: dict[str, list[Partition]] = {member: [] for member in members}
    order = list(members)
    turn = 0
    for topic in dict.fromkeys(topic for topics in members.values() for topic in topics):
        for partition in range(partitions.get(topic, 0)):
            while topic not in members[order[turn % len(order)]]:
                turn += 1
            shares[order[turn % len(order)]].append((topic, partition))
            turn += 1
    return shares


# What the members of a group tell each other is in the format of Kafka's consumer protocol, version 0.


def write_subscription(topics: Sequence[str]) -> bytes:
    writer = Writer().int16(0).int16(len(topics))
    for topic in topics:
        writer.string(topic)
    return bytes(writer.blob(b"").buffer)


def read_subscription(data: bytes) -> list[str]:
    if not data:
        return []
    reader = Reader(data)
    reader.int16()
    return [reader.string() or "" for _ in range(reader.int16())]


def write_assignment(partitions: Sequence[Partition]) -> bytes:
    by_topic: dict[str, list[int]] = {}
    for topic, partition in partitions:
        by_topic.setdefault(topic, []).append(partition)
    writer = Writer().int16(0).int16(len(by_topic))
    for topic, numbers in by_topic.items():
        writer.string(topic).int32(len(numbers))
        for number in numbers:
            writer.int32(number)
    return bytes(writer.blob(b"").buffer)


def read_assignment(data: bytes) -> list[Partition]:
    if not data:
        return []
    reader = Reader(data)
    reader.int16()
    assigned = []
    for _ in range(reader.int16()):
        topic = reader.string() or ""
        assigned += [(topic, reader.int32()) for _ in range(reader.int32())]
    return assigned
