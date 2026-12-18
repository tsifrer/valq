import asyncio
import logging
import time
from datetime import UTC, datetime

import pytest
from valkey.exceptions import ConnectionError as ValkeyConnectionError

from valq import Cron
from valq.storage import Storage
from valq.worker import Worker

STREAM = "valq:{datahub}:stream"
JOB_X = "valq:{datahub}:job:x"

ran = []


async def work():
    ran.append("work")


def block_the_loop():
    time.sleep(0.3)


async def blocker():
    block_the_loop()


@pytest.fixture(autouse=True)
def _reset():
    ran.clear()


def fail_once(mocker, target, attribute):
    original = getattr(target, attribute)
    calls = []

    async def flaky(*args, **kwargs):
        calls.append(args)
        if len(calls) == 1:
            raise ValkeyConnectionError("connection reset")
        return await original(*args, **kwargs)

    mocker.patch.object(target, attribute, flaky)
    return calls


def test_client_retries_connection_errors(make_queue):
    connection = make_queue("datahub").storage.client.connection_pool.make_connection()

    assert connection.retry._retries == 5
    assert ValkeyConnectionError in connection.retry._supported_errors


async def test_failed_start_still_finishes_the_job(make_queue, client, mocker, caplog):
    q = make_queue("datahub", tasks=[work])
    task = q.tasks["tests.test_resilience.work"]
    await task.enqueue(_job_id="x")
    fail_once(mocker, q.storage, "start")

    with caplog.at_level(logging.ERROR, logger="valq.worker"):
        await q.run(burst=True)

    assert ran == []
    assert "job x could not be started, dropping it" in caplog.text
    assert not await client.exists(JOB_X)
    assert (await client.xpending(STREAM, "valq"))["pending"] == 0
    assert (await task.enqueue(_job_id="x")).status == "enqueued"


async def test_own_entry_left_by_a_failed_finish_is_dropped(make_queue, client, mocker):
    q = make_queue("datahub", tasks=[work])
    await q.tasks["tests.test_resilience.work"].enqueue(_job_id="x")
    worker = Worker(q)
    await q.storage.ensure_group()
    await q.storage.heartbeat(worker.id, 60_000)
    [entry] = await q.storage.read(worker.id, 1, None)
    mocker.patch.object(Storage, "finish", side_effect=ValkeyConnectionError())
    worker.held.add(entry.id)

    await worker._execute(entry)
    assert ran == ["work"]
    assert worker.held == set()
    assert await client.exists(JOB_X)

    mocker.stopall()
    await worker._drop_abandoned()

    assert not await client.exists(JOB_X)
    assert (await client.xpending(STREAM, "valq"))["pending"] == 0


async def test_own_entries_still_held_are_kept(make_queue, client):
    q = make_queue("datahub", tasks=[work])
    await q.tasks["tests.test_resilience.work"].enqueue(_job_id="x")
    worker = Worker(q)
    await q.storage.ensure_group()
    await q.storage.heartbeat(worker.id, 60_000)
    [entry] = await q.storage.read(worker.id, 1, None)
    worker.held.add(entry.id)

    await worker._drop_abandoned()

    assert await client.exists(JOB_X)
    assert (await client.xpending(STREAM, "valq"))["pending"] == 1


async def test_failed_read_is_retried(make_queue, background, until, mocker, caplog):
    mocker.patch("valq.worker.READ_RETRY_S", 0.01)
    q = make_queue("datahub", tasks=[work])
    calls = fail_once(mocker, q.storage, "read")

    with caplog.at_level(logging.ERROR, logger="valq.worker"):
        run = background(q)
        await q.tasks["tests.test_resilience.work"].enqueue()
        await until(lambda: asyncio.sleep(0, ran == ["work"]))

    assert len(calls) >= 2
    assert "failed to read jobs, retrying" in caplog.text
    assert not run.done()


async def test_worker_recreates_a_deleted_group(make_queue, client, background, until):
    q = make_queue("datahub", tasks=[work])
    worker = Worker(q, block_ms=50)
    background(worker)
    await until(lambda: client.exists(STREAM))

    await client.delete(STREAM)
    await q.tasks["tests.test_resilience.work"].enqueue()

    await until(lambda: asyncio.sleep(0, ran == ["work"]), timeout=5)


async def test_failed_cron_enqueue_is_retried_on_the_next_tick(
    make_queue, mocker, caplog
):
    now = datetime(2026, 1, 1, 0, 0, 30, tzinfo=UTC)
    q = make_queue("datahub", crons=[Cron(work, "0 * * * *")])
    worker = Worker(q, clock=lambda: now)
    await worker.crons.tick()
    calls = fail_once(mocker, q.storage, "enqueue")

    now = datetime(2026, 1, 1, 1, 0, 0, tzinfo=UTC)
    with caplog.at_level(logging.ERROR, logger="valq.cron"):
        await worker.crons.tick()
    assert "failed to enqueue, retrying" in caplog.text

    now = datetime(2026, 1, 1, 1, 0, 1, tzinfo=UTC)
    await worker.crons.tick()

    assert [call[4] for call in calls] == [
        int(datetime(2026, 1, 1, 1, tzinfo=UTC).timestamp() * 1000)
    ] * 2
    await worker.run(burst=True)
    assert ran == ["work"]


async def test_failed_cron_enqueue_does_not_block_other_crons(
    make_queue, client, mocker
):
    now = datetime(2026, 1, 1, 0, 0, 30, tzinfo=UTC)

    async def other():
        ran.append("other")

    q = make_queue(
        "datahub",
        crons=[Cron(work, "* * * * *"), Cron(other, "* * * * *", name="other")],
    )
    worker = Worker(q, clock=lambda: now)
    await worker.crons.tick()
    fail_once(mocker, q.storage, "enqueue")

    now = datetime(2026, 1, 1, 0, 1, 0, tzinfo=UTC)
    await worker.crons.tick()

    assert await client.exists("valq:{datahub}:job:cron:other")
    assert not await client.exists("valq:{datahub}:job:cron:tests.test_resilience.work")


async def test_blocked_event_loop_is_reported(
    make_queue, background, until, mocker, caplog
):
    mocker.patch("valq.worker.STALL_CHECK_S", 0.05)
    mocker.patch("valq.worker.STALL_WARNING_S", 0.1)
    q = make_queue("datahub", tasks=[blocker])

    with caplog.at_level(logging.WARNING, logger="valq.worker"):
        background(q)
        await asyncio.sleep(0.1)
        await q.tasks["tests.test_resilience.blocker"].enqueue()
        await until(lambda: asyncio.sleep(0, "event loop was blocked" in caplog.text))


async def test_blocked_event_loop_is_reported_while_a_heartbeat_is_in_flight(
    make_queue, background, until, mocker, caplog
):
    mocker.patch("valq.worker.HEARTBEAT_S", 0.01)
    mocker.patch("valq.worker.STALL_CHECK_S", 0.05)
    mocker.patch("valq.worker.STALL_WARNING_S", 0.1)
    q = make_queue("datahub", tasks=[blocker])
    beats = []

    async def heartbeat_that_hangs_after_the_first(worker_id, ttl_ms):
        beats.append(worker_id)
        if len(beats) > 1:
            await asyncio.Event().wait()

    mocker.patch.object(q.storage, "heartbeat", heartbeat_that_hangs_after_the_first)

    with caplog.at_level(logging.WARNING, logger="valq.worker"):
        background(q)
        await asyncio.sleep(0.1)
        await q.tasks["tests.test_resilience.blocker"].enqueue()
        await until(lambda: asyncio.sleep(0, "event loop was blocked" in caplog.text))
    assert len(beats) > 1
