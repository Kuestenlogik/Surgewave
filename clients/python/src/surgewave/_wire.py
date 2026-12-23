"""The bytes of the Surgewave native protocol: frames, primitives, LZ4 blocks and the partition hash.

The specification is ``docs/transport/native-protocol.md``.
"""

from __future__ import annotations

import struct
from collections.abc import Mapping
from enum import IntEnum

from .errors import SurgewaveError

MAGIC = b"SRWV"
VERSION = 1
REQUEST_HEADER = struct.Struct(">BBIHi")
RESPONSE_HEADER = struct.Struct(">BBIHHi")
MAX_PAYLOAD = 100 * 1024 * 1024
FLAG_COMPRESSED = 0x01


class OpCode(IntEnum):
    """The operations this client uses."""

    HANDSHAKE = 0x0001
    PING = 0x0002
    GET_METADATA = 0x0004
    PRODUCE = 0x0100
    FETCH = 0x0200
    COMMIT_OFFSET = 0x0300
    FETCH_OFFSET = 0x0301
    LIST_OFFSETS = 0x0302
    JOIN_GROUP = 0x0400
    SYNC_GROUP = 0x0401
    LEAVE_GROUP = 0x0402
    HEARTBEAT = 0x0403
    FIND_COORDINATOR = 0x0407
    CREATE_TOPIC = 0x0500
    DELETE_TOPIC = 0x0501


class WireError(SurgewaveError):
    """Bytes that are not what the protocol says they are."""


class Writer:
    """Appends big-endian primitives to a buffer."""

    __slots__ = ("buffer",)

    def __init__(self) -> None:
        self.buffer = bytearray()

    def int8(self, value: int) -> Writer:
        self.buffer += value.to_bytes(1, "big", signed=True)
        return self

    def int16(self, value: int) -> Writer:
        self.buffer += value.to_bytes(2, "big", signed=True)
        return self

    def int32(self, value: int) -> Writer:
        self.buffer += value.to_bytes(4, "big", signed=True)
        return self

    def int64(self, value: int) -> Writer:
        self.buffer += value.to_bytes(8, "big", signed=True)
        return self

    def string(self, value: str | None) -> Writer:
        """A length of two bytes and UTF-8; -1 says there is none."""
        if value is None:
            return self.int16(-1)
        encoded = value.encode()
        if len(encoded) > 0x7FFF:
            raise ValueError(f"a string of {len(encoded)} bytes does not fit the protocol, which takes {0x7FFF}")
        self.int16(len(encoded))
        self.buffer += encoded
        return self

    def blob(self, value: bytes | None) -> Writer:
        """A length of four bytes and the bytes; -1 says there are none."""
        if value is None:
            return self.int32(-1)
        self.int32(len(value))
        self.buffer += value
        return self

    def headers(self, headers: Mapping[str, bytes | None] | None) -> Writer:
        """The header block of a record, whose keys have a length of four bytes."""
        if not headers:
            return self.int32(0)
        self.int32(len(headers))
        for key, value in headers.items():
            self.blob(key.encode())
            self.blob(value)
        return self


class Reader:
    """Reads big-endian primitives, and says so where the bytes end early."""

    __slots__ = ("_data", "_position")

    def __init__(self, data: bytes) -> None:
        self._data = data
        self._position = 0

    @property
    def remaining(self) -> int:
        return len(self._data) - self._position

    def raw(self, count: int) -> bytes:
        if count < 0 or count > self.remaining:
            raise WireError(f"{count} bytes asked for at {self._position}, {self.remaining} left")
        start = self._position
        self._position = start + count
        return self._data[start : self._position]

    def uint8(self) -> int:
        return self.raw(1)[0]

    def uint16(self) -> int:
        return int.from_bytes(self.raw(2), "big")

    def int16(self) -> int:
        return int.from_bytes(self.raw(2), "big", signed=True)

    def int32(self) -> int:
        return int.from_bytes(self.raw(4), "big", signed=True)

    def int64(self) -> int:
        return int.from_bytes(self.raw(8), "big", signed=True)

    def string(self) -> str | None:
        length = self.int16()
        return None if length < 0 else self.raw(length).decode()

    def blob(self) -> bytes | None:
        length = self.int32()
        return None if length < 0 else self.raw(length)

    def headers(self) -> dict[str, bytes | None]:
        return {(self.blob() or b"").decode(): self.blob() for _ in range(self.int32())}


def decompress(payload: bytes) -> bytes:
    """An LZ4 block behind its original size, which a frame with the ``Compressed`` flag carries."""
    size = Reader(payload).int32()
    if not 0 <= size <= MAX_PAYLOAD:
        raise WireError(f"a compressed payload claims {size} bytes")
    return _decompress_block(payload[4:], size)


def _decompress_in_python(block: bytes, size: int) -> bytes:
    out = bytearray()
    position = 0
    end = len(block)
    try:
        while position < end:
            token = block[position]
            position += 1

            literals = token >> 4
            if literals == 15:
                while True:
                    more = block[position]
                    position += 1
                    literals += more
                    if more != 255:
                        break
            if literals > end - position:
                raise WireError("the literals of an LZ4 block go beyond its end")
            out += block[position : position + literals]
            position += literals
            if position == end:
                break  # the last sequence has literals only

            distance = block[position] | block[position + 1] << 8
            position += 2
            if distance == 0 or distance > len(out):
                raise WireError("a match of an LZ4 block refers to before its beginning")
            length = (token & 15) + 4
            if length == 19:
                while True:
                    more = block[position]
                    position += 1
                    length += more
                    if more != 255:
                        break
            if len(out) + length > size:
                raise WireError("an LZ4 block is larger than it says")
            start = len(out) - distance
            if distance >= length:
                out += out[start : start + length]
            else:  # it overlaps itself: a pattern that repeats
                pattern = bytes(out[start:])
                out += (pattern * (length // distance + 1))[:length]
    except IndexError:
        raise WireError("an LZ4 block ends early") from None
    if len(out) != size:
        raise WireError(f"an LZ4 block has {len(out)} bytes and says {size}")
    return bytes(out)


try:
    from lz4.block import LZ4BlockError
    from lz4.block import decompress as _lz4_decompress
except ImportError:
    _decompress_block = _decompress_in_python
else:

    def _decompress_block(block: bytes, size: int) -> bytes:
        try:
            out: bytes = _lz4_decompress(block, uncompressed_size=size)
        except LZ4BlockError as error:
            raise WireError(f"a damaged LZ4 block: {error}") from error
        if len(out) != size:
            raise WireError(f"an LZ4 block has {len(out)} bytes and says {size}")
        return out


def murmur2(data: bytes) -> int:
    """Kafka's hash of a key, as an unsigned number of 32 bits."""
    mask = 0xFFFFFFFF
    m = 0x5BD1E995
    length = len(data)
    h = 0x9747B28C ^ length
    whole = length & ~3
    for (k,) in struct.iter_unpack("<I", data[:whole]):
        k = k * m & mask
        k ^= k >> 24
        h = (h * m & mask) ^ (k * m & mask)
    if rest := data[whole:]:
        h = (h ^ int.from_bytes(rest, "little")) * m & mask
    h ^= h >> 13
    h = h * m & mask
    return h ^ h >> 15


def partition_of(key: bytes, partitions: int) -> int:
    """The partition Kafka's own clients choose for a key."""
    return (murmur2(key) & 0x7FFFFFFF) % partitions
