import asyncio
from contextlib import suppress

import pytest
import valkey.asyncio as valkey

from valq.worker import Worker

state = {"running": 0, "peak": 0, "done": 0}


async def slow():
    state["running"] += 1
    state["peak"] = max(state["peak"], state["running"])
    await asyncio.sleep(0.05)
    state["running"] -= 1
    state["done"] += 1


async def boom():
    raise RuntimeError("boom")


def test_worker_ids_are_unique(make_queue):
    q = make_queue()

    assert Worker(q).id != Worker(q).id


async def test_queue_max_jobs_is_the_default(make_queue):
    state.update(running=0, peak=0, done=0)
    q = make_queue("datahub", tasks=[slow], max_jobs=2)
    for _ in range(5):
        await q.tasks["tests.test_worker.slow"].enqueue()

    await q.run(burst=True)

    assert state["done"] == 5
    assert state["peak"] == 2


async def test_worker_respects_max_jobs(make_queue, client):
    state.update(running=0, peak=0, done=0)
    q = make_queue("datahub", tasks=[slow], max_jobs=3)
    task = q.tasks["tests.test_worker.slow"]
    for _ in range(7):
        await task.enqueue()

    await q.run(burst=True)

    assert state["done"] == 7
    assert state["peak"] == 3


async def test_failed_job_is_removed(make_queue, client):
    q = make_queue("datahub", tasks=[boom])

    _, job_id = await q.tasks["tests.test_worker.boom"].enqueue()
    await q.run(burst=True)

    assert not await client.exists(f"valq:{{datahub}}:job:{job_id}")
    pending = await client.xpending("valq:{datahub}:stream", "valq")
    assert pending["pending"] == 0


async def test_unknown_function_is_dropped(make_queue, client):
    producer = make_queue("datahub", tasks=[boom])
    consumer = make_queue("datahub")

    _, job_id = await producer.tasks["tests.test_worker.boom"].enqueue()
    await consumer.run(burst=True)

    assert not await client.exists(f"valq:{{datahub}}:job:{job_id}")


async def test_blocking_worker_picks_up_new_jobs(make_queue):
    state.update(running=0, peak=0, done=0)
    q = make_queue("datahub", tasks=[slow])
    worker = Worker(q, block_ms=100)
    run = asyncio.create_task(worker.run())

    await asyncio.sleep(0.2)
    await q.tasks["tests.test_worker.slow"].enqueue()
    for _ in range(50):
        if state["done"]:
            break
        await asyncio.sleep(0.05)
    run.cancel()
    with suppress(asyncio.CancelledError):
        await run

    assert state["done"] == 1


@pytest.mark.timeout(20)
async def test_idle_worker_outlives_the_client_socket_timeout(
    make_queue, background, until
):
    state.update(running=0, peak=0, done=0)
    q = make_queue("datahub", tasks=[slow])
    run = background(Worker(q))

    await asyncio.sleep(6)
    assert not run.done()

    await q.tasks["tests.test_worker.slow"].enqueue()

    async def done():
        return state["done"] == 1

    await until(done)


async def test_job_whose_hash_vanished_is_acknowledged(make_queue, client):
    q = make_queue("datahub", tasks=[boom])

    _, job_id = await q.tasks["tests.test_worker.boom"].enqueue()
    await client.delete(f"valq:{{datahub}}:job:{job_id}")
    await q.run(burst=True)

    assert not await client.exists(f"valq:{{datahub}}:job:{job_id}")
    pending = await client.xpending("valq:{datahub}:stream", "valq")
    assert pending["pending"] == 0


seen = []


async def inspect_job_keys(url):
    client = valkey.from_url(url)
    async for key in client.scan_iter("valq:{datahub}:job:*"):
        entry = await client.get(key)
        pending = await client.xpending_range(
            "valq:{datahub}:stream", "valq", entry, entry, 1
        )
        seen.append((entry, len(pending)))
    await client.aclose()


async def test_running_job_keeps_its_key_and_pending_entry(make_queue, valkey_url):
    seen.clear()
    q = make_queue("datahub", tasks=[inspect_job_keys])

    await q.tasks["tests.test_worker.inspect_job_keys"].enqueue(valkey_url)
    await q.run(burst=True)

    assert len(seen) == 1
    assert seen[0][1] == 1
