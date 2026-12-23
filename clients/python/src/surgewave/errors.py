"""What goes wrong: a request the broker refuses, and a broker that does not answer."""

from __future__ import annotations

from enum import IntEnum


class ErrorCode(IntEnum):
    """The broker's error codes that this client acts on or a caller is likely to meet."""

    UNKNOWN_ERROR = 1
    INVALID_REQUEST = 2
    TOPIC_NOT_FOUND = 3
    PARTITION_NOT_FOUND = 4
    NOT_LEADER = 5
    AUTHENTICATION_FAILED = 6
    AUTHORIZATION_FAILED = 7
    INVALID_OFFSET = 8
    MESSAGE_TOO_LARGE = 9
    GROUP_NOT_FOUND = 10
    REBALANCE_IN_PROGRESS = 11
    INVALID_SESSION = 12
    TIMEOUT = 13
    MEMBER_ID_REQUIRED = 14
    UNKNOWN_MEMBER_ID = 15
    ILLEGAL_GENERATION = 16
    INCONSISTENT_GROUP_PROTOCOL = 17
    GROUP_NOT_EMPTY = 18
    GROUP_AUTHORIZATION_FAILED = 19
    NOT_COORDINATOR = 20
    COORDINATOR_NOT_AVAILABLE = 21
    INTERNAL_ERROR = 22
    NOT_CONTROLLER = 23
    INVALID_RECORD = 24
    NOT_ENOUGH_REPLICAS = 25
    NOT_ENOUGH_REPLICAS_AFTER_APPEND = 26
    INVALID_CONFIG = 50


class SurgewaveError(Exception):
    """The base of every error this package raises."""


class BrokerError(SurgewaveError):
    """The broker refused a request."""

    def __init__(self, code: int, message: str = "") -> None:
        try:
            self.code: int = ErrorCode(code)
            name = ErrorCode(code).name
        except ValueError:
            self.code = code
            name = f"error {code}"
        self.message = message
        super().__init__(f"{name}: {message}" if message else name)


class ConnectionLostError(SurgewaveError):
    """No broker could be reached, or the connection ended before the answer came.

    A record whose send fails with this may or may not have been written.
    """


class RequestTimeoutError(SurgewaveError):
    """The answer did not come in time. A record whose send fails with this may or may not have been written."""


class ClosedError(SurgewaveError):
    """The client, producer or consumer has been closed."""
