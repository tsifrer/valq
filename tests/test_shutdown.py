import asyncio
import os
import signal
from datetime import UTC, datetime

import pytest

from valq import Cron
from valq.worker import Worker

STREAM = "valq:{datahub}:stream"

ran = []


async def quick():
    ran.append("quick")
    await asyncio.sleep(0.2)


async def stubborn():
    ran.append("stubborn")
    await asyncio.sleep(10)


@pytest.fixture(autouse=True)
def _reset():
    ran.clear()


def status_is(job_status, queue, job_id, status):
    async def check():
        return await job_status(queue, job_id) == status

    return check


async def assert_dropped(client, job_status, queue, job_id):
    assert await job_status(queue, job_id) is None
    assert (await client.xpending(STREAM, "valq"))["pending"] == 0
    assert await client.xlen(STREAM) == 0


async def test_sigterm_finishes_running_jobs_and_starts_no_new_ones(
    make_queue, background, until, job_status
):
    q = make_queue("datahub", tasks=[quick], max_jobs=1)
    task = q.tasks["tests.test_shutdown.quick"]
    _, running = await task.enqueue()
    _, waiting = await task.enqueue()
    run = background(q)
    await until(status_is(job_status, q, running, "running"))

    os.kill(os.getpid(), signal.SIGTERM)
    await run

    assert ran == ["quick"]
    assert await job_status(q, running) is None
    assert await job_status(q, waiting) == "queued"


async def test_jobs_read_when_stopping_still_run_within_the_grace_period(
    make_queue, client, background, until
):
    q = make_queue("datahub", tasks=[quick], max_jobs=2)
    task = q.tasks["tests.test_shutdown.quick"]
    worker = Worker(q)
    run = background(worker)
    await until(lambda: asyncio.sleep(0, worker._reader is not None))
    await task.enqueue()
    await task.enqueue()
    await until(lambda: asyncio.sleep(0, len(worker.running) == 2))

    worker.stop()
    await run

    assert ran == ["quick", "quick"]
    assert await client.xlen(STREAM) == 0


async def test_job_running_past_graceful_timeout_is_dropped(
    make_queue, client, background, until, job_status
):
    q = make_queue("datahub", tasks=[stubborn], graceful_timeout=0.1)
    _, job_id = await q.tasks["tests.test_shutdown.stubborn"].enqueue()
    run = background(q)
    await until(status_is(job_status, q, job_id, "running"))

    q.stop()
    await run

    await assert_dropped(client, job_status, q, job_id)
    await q.run(burst=True)
    assert ran == ["stubborn"]


async def test_cron_run_past_graceful_timeout_is_dropped(
    make_queue, client, background, until
):
    clock = lambda: datetime(2026, 1, 1, 0, 0, 30, tzinfo=UTC)
    q = make_queue(
        "datahub",
        crons=[Cron(stubborn, "* * * * *", run_at_startup=True)],
        graceful_timeout=0.1,
    )
    worker = Worker(q, clock=clock)
    run = background(worker)

    async def started():
        return ran == ["stubborn"]

    await until(started)
    worker.stop()
    await run

    assert await client.keys("valq:{datahub}:job:*") == []
    assert await client.xlen(STREAM) == 0


@pytest.mark.parametrize(
    "signals", [[signal.SIGTERM, signal.SIGTERM], [signal.SIGTERM, signal.SIGINT]]
)
async def test_second_signal_cancels_at_once(
    make_queue, client, background, until, job_status, signals
):
    q = make_queue("datahub", tasks=[stubborn], graceful_timeout=30)
    _, job_id = await q.tasks["tests.test_shutdown.stubborn"].enqueue()
    run = background(q)
    await until(status_is(job_status, q, job_id, "running"))

    for sig in signals:
        os.kill(os.getpid(), sig)
        await asyncio.sleep(0.05)
    async with asyncio.timeout(2):
        await run

    await assert_dropped(client, job_status, q, job_id)


async def test_sigint_alone_cancels_at_once(
    make_queue, client, background, until, job_status
):
    q = make_queue("datahub", tasks=[stubborn], graceful_timeout=30)
    _, job_id = await q.tasks["tests.test_shutdown.stubborn"].enqueue()
    run = background(q)
    await until(status_is(job_status, q, job_id, "running"))

    os.kill(os.getpid(), signal.SIGINT)
    async with asyncio.timeout(2):
        await run

    await assert_dropped(client, job_status, q, job_id)


async def test_cancelling_the_run_drops_running_jobs(
    make_queue, client, until, job_status
):
    q = make_queue("datahub", tasks=[stubborn], graceful_timeout=30)
    _, job_id = await q.tasks["tests.test_shutdown.stubborn"].enqueue()
    run = asyncio.create_task(q.run())
    await until(status_is(job_status, q, job_id, "running"))

    run.cancel()
    with pytest.raises(asyncio.CancelledError):
        async with asyncio.timeout(2):
            await run

    await assert_dropped(client, job_status, q, job_id)
