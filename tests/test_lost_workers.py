import asyncio
import logging
from datetime import UTC, datetime

import pytest

from valq import Cron
from valq.worker import Worker

STREAM = "valq:{datahub}:stream"

ran = []


async def work():
    ran.append("work")


async def busy():
    ran.append("busy")
    await asyncio.sleep(0.5)


@pytest.fixture(autouse=True)
def _reset():
    ran.clear()


async def crash_holding(q, start=True):
    await q.storage.ensure_group()
    [entry] = await q.storage.read("dead", 1, None)
    if start:
        await q.storage.start(entry)
    return entry


async def consumers(client):
    return {c["name"].decode() for c in await client.xinfo_consumers(STREAM, "valq")}


@pytest.mark.parametrize("start", [True, False])
async def test_jobs_of_a_dead_worker_are_dropped_not_rerun(
    make_queue, client, caplog, start
):
    q = make_queue("datahub")
    task = q.task(work)
    await task.enqueue(_job_id="x")
    await crash_holding(q, start=start)

    with caplog.at_level(logging.WARNING, logger="valq.worker"):
        await q.run(burst=True)

    assert ran == []
    assert "job x was abandoned, dropping it" in caplog.text
    assert not await client.exists("valq:{datahub}:job:x")
    assert await client.xlen(STREAM) == 0
    assert (await client.xpending(STREAM, "valq"))["pending"] == 0
    assert (await task.enqueue(_job_id="x")).status == "enqueued"


async def test_cron_run_of_a_dead_worker_is_dropped_and_frees_the_cron(
    make_queue, client
):
    clock = lambda: datetime(2026, 1, 1, 0, 0, 30, tzinfo=UTC)
    q = make_queue(
        "datahub", crons=[Cron(work, "* * * * *", run_at_startup=True, job_timeout=60)]
    )
    await Worker(q, clock=clock).crons.tick()
    await crash_holding(q)

    await Worker(q, clock=clock).run(burst=True)

    assert ran == []
    assert await client.keys("valq:{datahub}:job:*") == []
    assert (await client.xpending(STREAM, "valq"))["pending"] == 0


async def test_job_on_a_live_worker_is_not_dropped(
    make_queue, background, until, job_status
):
    q = make_queue("datahub")
    _, job_id = await q.task(busy, job_timeout=1).enqueue()
    run = background(q)
    await until(lambda: has_status(job_status, q, job_id, "running"))

    other = make_queue("datahub")
    other.task(busy, job_timeout=1)
    await other.run(burst=True)
    await until(lambda: has_status(job_status, q, job_id, None))

    assert ran == ["busy"]
    assert not run.done()


async def test_worker_whose_heartbeat_expired_loses_its_jobs(make_queue, client):
    q = make_queue("datahub")
    await q.task(work).enqueue()
    await q.storage.ensure_group()
    await q.storage.heartbeat("stalled", 100)
    await q.storage.read("stalled", 1, None)

    await q.run(burst=True)
    assert (await client.xpending(STREAM, "valq"))["pending"] == 1

    await asyncio.sleep(0.15)
    await q.run(burst=True)

    assert ran == []
    assert (await client.xpending(STREAM, "valq"))["pending"] == 0


async def test_stalled_worker_skips_jobs_dropped_while_it_was_stalled(
    make_queue, client
):
    q = make_queue("datahub")
    await q.task(work).enqueue(_job_id="x")
    entry = await crash_holding(q, start=False)
    await q.run(burst=True)

    assert await q.storage.start(entry) == "missing"
    await q.storage.finish(entry)

    assert ran == []
    assert await client.xlen(STREAM) == 0


async def test_idle_dead_consumers_are_removed(make_queue, client):
    q = make_queue("datahub")
    await q.storage.ensure_group()
    await q.storage.read("dead", 1, None)
    assert await consumers(client) == {"dead"}

    await q.run(burst=True)

    assert "dead" not in await consumers(client)


async def test_stopped_worker_is_forgotten_by_the_next_worker(
    make_queue, client, background, until
):
    q = make_queue("datahub")
    worker = Worker(q)
    run = background(worker)
    await until(lambda: client.exists(f"valq:{{datahub}}:worker:{worker.id}"))
    await until(lambda: consumers_include(client, worker.id))

    worker.stop()
    await run
    assert not await client.exists(f"valq:{{datahub}}:worker:{worker.id}")

    await q.run(burst=True)
    assert worker.id not in await consumers(client)


async def test_entries_a_stopped_worker_never_ran_are_dropped(make_queue, client):
    q = make_queue("datahub", tasks=[work])
    await q.tasks["tests.test_lost_workers.work"].enqueue()
    worker = Worker(q)
    await q.storage.ensure_group()
    await q.storage.read(worker.id, 1, None)

    worker.stop()
    await worker.run()
    await q.run(burst=True)

    assert ran == []
    assert await client.xlen(STREAM) == 0
    assert await client.keys("valq:{datahub}:job:*") == []


async def consumers_include(client, name):
    return name in await consumers(client)


async def has_status(job_status, queue, job_id, status):
    return await job_status(queue, job_id) == status
