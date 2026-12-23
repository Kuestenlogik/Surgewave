import os
import uuid
from collections.abc import AsyncIterator

import pytest

from surgewave import Client


def server(name: str) -> str:
    """The broker clients/testing/with-brokers.mjs has started; without it these tests do not run."""
    if not (address := os.environ.get(name)):
        pytest.skip(f"{name} is not set: run the tests with clients/testing/with-brokers.mjs")
    return address


@pytest.fixture
async def client() -> AsyncIterator[Client]:
    async with Client(server("SURGEWAVE_BOOTSTRAP")) as client:
        yield client


@pytest.fixture
async def cluster() -> AsyncIterator[Client]:
    async with Client(server("SURGEWAVE_CLUSTER")) as client:
        yield client


@pytest.fixture
def name() -> str:
    """A name no other test uses."""
    return f"python-{uuid.uuid4().hex[:12]}"
