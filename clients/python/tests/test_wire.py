"""The bytes, without a broker."""

import contextlib
import random

import pytest

from surgewave._group import divide, read_assignment, read_subscription, write_assignment, write_subscription
from surgewave._wire import (
    Reader,
    WireError,
    Writer,
    _decompress_in_python,
    decompress,
    murmur2,
    partition_of,
)
from surgewave.client import _address


@pytest.mark.parametrize(
    ("key", "expected"),
    [
        # From UtilsTest of Apache Kafka.
        (b"21", -973932308),
        (b"foobar", -790332482),
        (b"a-little-bit-long-string", -985981536),
        (b"a-little-bit-longer-string", -1486304829),
        (b"lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8", -58897971),
        (b"abc", 479470107),
    ],
)
def test_the_hash_of_a_key_is_kafkas(key: bytes, expected: int) -> None:
    assert murmur2(key) == expected & 0xFFFFFFFF
    assert partition_of(key, 7) == (expected & 0x7FFFFFFF) % 7


def test_strings_blobs_and_headers_tell_none_from_empty() -> None:
    writer = (
        Writer().string(None).string("").string("příliš").blob(None).blob(b"").headers({"a": None, "b": b"", "c": b"1"})
    )
    reader = Reader(bytes(writer.buffer))
    assert [reader.string() for _ in range(3)] == [None, "", "příliš"]
    assert [reader.blob() for _ in range(2)] == [None, b""]
    assert reader.headers() == {"a": None, "b": b"", "c": b"1"}
    assert reader.remaining == 0


def test_a_string_that_does_not_fit_is_refused() -> None:
    with pytest.raises(ValueError, match="does not fit"):
        Writer().string("x" * 0x8000)


def test_a_payload_that_ends_early_is_an_error() -> None:
    with pytest.raises(WireError):
        Reader(b"\x00\x05ab").string()


BYTES = bytes(range(256)) * 2
END = b"the last bytes"  # a block has to end in literals, which the lz4 package insists on


def _block(*sequences: tuple[bytes, int, int]) -> bytes:
    """An LZ4 block out of literals, distance and length; a length of 0 is the last sequence."""

    def rest(count: int) -> bytes:
        return b"" if count < 15 else bytes([255] * ((count - 15) // 255) + [(count - 15) % 255])

    out = b""
    for literals, distance, length in sequences:
        match = length - 4 if length else 0
        out += bytes([min(len(literals), 15) << 4 | min(match, 15)]) + rest(len(literals)) + literals
        if length:
            out += distance.to_bytes(2, "little") + rest(match)
    return out


@pytest.mark.parametrize(
    ("block", "expected"),
    [
        (_block((b"hello", 0, 0)), b"hello"),
        (_block((b"ab", 2, 10), (END, 0, 0)), b"ab" * 6 + END),
        (_block((b"x", 1, 1000), (END, 0, 0)), b"x" * 1001 + END),
        (_block((BYTES, 512, 300), (END, 0, 0)), BYTES + BYTES[:300] + END),
        (_block((b"abcdefgh", 8, 4), (b"", 3, 7), (END, 0, 0)), b"abcdefgh" + b"abcd" + b"bcdbcdb" + END),
    ],
)
def test_an_lz4_block_is_decompressed(block: bytes, expected: bytes) -> None:
    assert _decompress_in_python(block, len(expected)) == expected
    assert decompress(len(expected).to_bytes(4, "big") + block) == expected


@pytest.mark.parametrize(
    "block",
    [
        b"",
        b"\x50he",  # literals beyond the end
        b"\x10a\x00\x00",  # a distance of 0
        b"\x10a\x05\x00",  # before the beginning
        b"\x10a\x01",  # half a distance
        b"\xf0",  # no length
        _block((b"x", 1, 1000), (b"yz", 0, 0)),  # larger than it says
    ],
)
def test_a_damaged_lz4_block_is_an_error(block: bytes) -> None:
    with pytest.raises(WireError):
        _decompress_in_python(block, 5)


def test_no_random_bytes_do_anything_else_to_the_decompression() -> None:
    chance = random.Random(4)
    for _ in range(5000):
        block = chance.randbytes(chance.randrange(40))
        with contextlib.suppress(WireError):
            assert len(_decompress_in_python(block, 64)) == 64


@pytest.mark.parametrize("size", [-1, 100 * 1024 * 1024 + 1])
def test_a_size_nobody_sends_is_not_allocated(size: int) -> None:
    with pytest.raises(WireError, match="claims"):
        decompress(size.to_bytes(4, "big", signed=True) + b"\x00")


def test_subscriptions_and_assignments_come_back() -> None:
    assert read_subscription(write_subscription(["b", "a"])) == ["b", "a"]
    assert read_assignment(write_assignment([("a", 0), ("b", 1), ("a", 2)])) == [("a", 0), ("a", 2), ("b", 1)]
    assert read_assignment(write_assignment([])) == []
    assert read_assignment(b"") == []


def test_partitions_go_to_those_who_subscribe_in_equal_shares() -> None:
    shares = divide({"m1": ["a", "b"], "m2": ["a"], "m3": ["b"]}, {"a": 3, "b": 3})
    assert sorted(p for share in shares.values() for p in share) == [(t, p) for t in "ab" for p in range(3)]
    assert {topic for topic, _ in shares["m2"]} == {"a"}
    assert {topic for topic, _ in shares["m3"]} == {"b"}

    shares = divide({"m1": ["a"], "m2": ["a"], "m3": ["a"]}, {"a": 7})
    assert sorted(map(len, shares.values())) == [2, 2, 3]


@pytest.mark.parametrize(
    ("server", "expected"),
    [("broker", ("broker", 9092)), ("broker:1", ("broker", 1)), ("[::1]", ("::1", 9092)), ("[::1]:7", ("::1", 7))],
)
def test_a_broker_is_named_with_or_without_its_port(server: str, expected: tuple[str, int]) -> None:
    assert _address(server) == expected
