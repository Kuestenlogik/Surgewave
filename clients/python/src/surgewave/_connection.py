"""One connection to one broker, which carries many requests at a time."""

from __future__ import annotations

import asyncio
import contextlib
import ssl
from typing import NamedTuple

from ._wire import (
    FLAG_COMPRESSED,
    MAGIC,
    MAX_PAYLOAD,
    REQUEST_HEADER,
    RESPONSE_HEADER,
    VERSION,
    OpCode,
    Reader,
    WireError,
    decompress,
)
from .errors import BrokerError, ConnectionLostError, RequestTimeoutError


class Address(NamedTuple):
    """Where a broker listens."""

    host: str
    port: int

    def __str__(self) -> str:
        return f"[{self.host}]:{self.port}" if ":" in self.host else f"{self.host}:{self.port}"


class Connection:
    """A connection whose answers are handed to the requests they name."""

    def __init__(self, address: Address, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.address = address
        self._reader = reader
        self._writer = writer
        self._pending: dict[int, asyncio.Future[bytes]] = {}
        self._next_id = 0
        self._ended: Exception | None = None
        self._receiving: asyncio.Task[None] | None = None

    @classmethod
    async def open(cls, address: Address, tls: ssl.SSLContext | None, timeout: float) -> Connection:
        """Connects and waits for the broker's greeting."""
        writer: asyncio.StreamWriter | None = None
        try:
            async with asyncio.timeout(timeout):
                reader, writer = await asyncio.open_connection(address.host, address.port, ssl=tls)
                connection = cls(address, reader, writer)
                writer.write(MAGIC + bytes([VERSION]))
                _, operation, payload = await connection._read_frame()
                if operation != OpCode.HANDSHAKE or not payload or payload[0] != VERSION:
                    raise WireError("it does not speak version 1 of the Surgewave native protocol")
        except (OSError, EOFError, WireError, BrokerError) as error:
            if writer is not None:
                writer.close()
            reason = "it did not answer in time" if isinstance(error, TimeoutError) else error
            raise ConnectionLostError(f"cannot connect to {address}: {reason}") from error
        except BaseException:
            if writer is not None:
                writer.close()
            raise
        connection._receiving = asyncio.create_task(connection._receive(), name=f"surgewave-{address}")
        return connection

    @property
    def usable(self) -> bool:
        return self._ended is None

    async def request(self, operation: OpCode, payload: bytes | bytearray, timeout: float) -> bytes:
        """Sends a request and returns the payload of its answer."""
        if len(payload) > MAX_PAYLOAD:
            raise ValueError(f"a request of {len(payload)} bytes is larger than the protocol takes ({MAX_PAYLOAD})")
        if self._ended is not None:
            raise self._lost()
        self._next_id = self._next_id % 0xFFFFFFFF + 1  # 0 is the greeting's
        request_id = self._next_id
        answer: asyncio.Future[bytes] = asyncio.get_running_loop().create_future()
        self._pending[request_id] = answer
        try:
            async with asyncio.timeout(timeout):
                # One write per frame, so that frames of concurrent requests do not mix.
                self._writer.write(REQUEST_HEADER.pack(0, 0, request_id, operation, len(payload)) + payload)
                with contextlib.suppress(ConnectionError):  # the receiving side says why
                    await self._writer.drain()
                return await answer
        except TimeoutError:
            raise RequestTimeoutError(f"{self.address} did not answer {operation.name} within {timeout:g} s") from None
        finally:
            self._pending.pop(request_id, None)
            if answer.done() and not answer.cancelled():
                answer.exception()  # taken note of, also where nobody waits for it any more

    async def _read_frame(self) -> tuple[int, int, bytes]:
        header = await self._reader.readexactly(RESPONSE_HEADER.size)
        flags, _, request_id, operation, code, length = RESPONSE_HEADER.unpack(header)
        if not 0 <= length <= MAX_PAYLOAD:
            raise WireError(f"a frame claims {length} bytes")
        payload = await self._reader.readexactly(length)
        if flags & FLAG_COMPRESSED:
            payload = decompress(payload)
        if code:
            self._refuse(request_id, BrokerError(code, _message_in(payload, operation)))
        return request_id, -1 if code else operation, payload

    def _refuse(self, request_id: int, error: BrokerError) -> None:
        if self._receiving is None:
            raise error  # the greeting
        if (waiting := self._pending.get(request_id)) and not waiting.done():
            waiting.set_exception(error)

    async def _receive(self) -> None:
        ended: Exception = ConnectionLostError(f"the connection to {self.address} is closed")
        try:
            while True:
                request_id, _, payload = await self._read_frame()
                if (waiting := self._pending.get(request_id)) and not waiting.done():
                    waiting.set_result(payload)
        except asyncio.IncompleteReadError:
            ended = ConnectionLostError(f"{self.address} closed the connection")
        except (OSError, WireError) as error:
            ended = ConnectionLostError(f"the connection to {self.address} ended: {error}")
        finally:
            self._ended = ended
            self._writer.close()
            for waiting in self._pending.values():
                if not waiting.done():
                    waiting.set_exception(self._lost())

    def _lost(self) -> ConnectionLostError:
        return ConnectionLostError(str(self._ended))

    async def close(self) -> None:
        if self._receiving is not None:
            self._receiving.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._receiving
        self._writer.close()
        with contextlib.suppress(OSError):
            await self._writer.wait_closed()


def _message_in(payload: bytes, operation: int) -> str:
    # Only an Error frame has words; another one repeats the code or has what the operation answers.
    if operation != 0xFF00:
        return ""
    try:
        return Reader(payload).string() or ""
    except (WireError, UnicodeDecodeError):
        return ""
