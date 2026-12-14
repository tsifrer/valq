import asyncio
import os

import pytest
import valkey.asyncio as valkey
from testcontainers.community.valkey import ValkeyContainer
from valkey.exceptions import ResponseError

from valq import Queue


def pytest_sessionstart(session):
    version = os.getenv("VALQ_TEST_VALKEY_VERSION", "9")
    session.config.valkey_container = ValkeyContainer(
        f"valkey/valkey:{version}"
    ).start()


def pytest_sessionfinish(session):
    container = getattr(session.config, "valkey_container", None)
    if container is not None:
        container.stop()


@pytest.fixture(scope="session")
def valkey_container(pytestconfig):
    return pytestconfig.valkey_container


@pytest.fixture(scope="session")
def valkey_url(valkey_container):
    host = valkey_container.get_container_host_ip()
    port = valkey_container.get_exposed_port()
    return f"valkey://{host}:{port}/0"


@pytest.fixture
async def client(valkey_url):
    client = valkey.from_url(valkey_url)
    await client.flushall()
    yield client
    await client.aclose()


@pytest.fixture
async def make_queue(client, valkey_url):
    queues = []

    def make(name="default", **kwargs):
        queue = Queue(name, url=valkey_url, **kwargs)
        queues.append(queue)
        return queue

    yield make

    for queue in queues:
        await queue.close()


@pytest.fixture
async def background():
    runs = []

    def start(worker, **options):
        run = asyncio.create_task(worker.run(**options))
        runs.append((worker, run))
        return run

    yield start

    for worker, _ in runs:
        worker.stop(immediate=True)
    await asyncio.gather(*(run for _, run in runs), return_exceptions=True)


@pytest.fixture
def job_status(client):
    async def status(queue, job_id):
        entry = await client.get(queue.keys.job(job_id))
        if entry is None:
            return None
        try:
            pending = await client.xpending_range(
                queue.keys.stream, "valq", entry, entry, 1
            )
        except ResponseError:
            pending = []
        return "running" if pending else "queued"

    return status


@pytest.fixture
def until():
    async def wait(check, timeout=3):
        async with asyncio.timeout(timeout):
            while not await check():
                await asyncio.sleep(0.01)

    return wait
