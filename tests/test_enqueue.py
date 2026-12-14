import asyncio

import pytest

from valq import Enqueued, EnqueueStatus

calls = []
events = {}


@pytest.fixture(autouse=True)
def _reset():
    calls.clear()
    events.update(started=asyncio.Event(), release=asyncio.Event())


async def record(*args, **kwargs):
    calls.append((args, kwargs))


async def blocking():
    events["started"].set()
    await events["release"].wait()
    calls.append("blocking")


async def test_enqueue_returns_status_and_generated_job_id(make_queue, client):
    q = make_queue("datahub", tasks=[record])

    enqueued = await q.tasks["tests.test_enqueue.record"].enqueue()
    status, job_id = enqueued

    assert isinstance(enqueued, Enqueued)
    assert status == EnqueueStatus.ENQUEUED
    assert len(job_id) == 32
    assert await client.exists(f"valq:{{datahub}}:job:{job_id}")


async def test_explicit_job_id_is_used(make_queue, client):
    q = make_queue("datahub", tasks=[record])

    enqueued = await q.tasks["tests.test_enqueue.record"].enqueue(_job_id="x")

    assert enqueued == (EnqueueStatus.ENQUEUED, "x")
    assert await client.exists("valq:{datahub}:job:x")


async def test_duplicate_while_queued_creates_nothing(make_queue, client):
    q = make_queue("datahub", tasks=[record])
    task = q.tasks["tests.test_enqueue.record"]

    first = await task.enqueue(1, _job_id="x")
    second = await task.enqueue(2, _job_id="x")

    assert first.status == EnqueueStatus.ENQUEUED
    assert second == (EnqueueStatus.DUPLICATE, "x")
    assert await client.xlen("valq:{datahub}:stream") == 1

    await q.run(burst=True)

    assert calls == [((1,), {})]


async def test_duplicate_while_running(make_queue, client):
    q = make_queue("datahub", tasks=[blocking])
    task = q.tasks["tests.test_enqueue.blocking"]

    await task.enqueue(_job_id="x")
    run = asyncio.create_task(q.run(burst=True))
    await asyncio.wait_for(events["started"].wait(), 5)

    assert (await task.enqueue(_job_id="x")).status == EnqueueStatus.DUPLICATE
    assert await client.xlen("valq:{datahub}:stream") == 1

    events["release"].set()
    await run

    assert calls == ["blocking"]


async def test_same_job_id_after_finish_succeeds(make_queue):
    q = make_queue("datahub", tasks=[record])
    task = q.tasks["tests.test_enqueue.record"]

    await task.enqueue(1, _job_id="x")
    await q.run(burst=True)
    again = await task.enqueue(2, _job_id="x")
    await q.run(burst=True)

    assert again == (EnqueueStatus.ENQUEUED, "x")
    assert calls == [((1,), {}), ((2,), {})]


async def test_without_job_id_the_same_function_is_enqueued_many_times(make_queue):
    q = make_queue("datahub", tasks=[record])
    task = q.tasks["tests.test_enqueue.record"]

    first = await task.enqueue(1)
    second = await task.enqueue(1)
    await q.run(burst=True)

    assert first.job_id != second.job_id
    assert calls == [((1,), {}), ((1,), {})]


async def test_task_kwarg_named_job_id_reaches_task(make_queue):
    q = make_queue("datahub", tasks=[record])
    task = q.tasks["tests.test_enqueue.record"]

    plain = await task.enqueue(job_id="mine")
    explicit = await task.enqueue(job_id="theirs", _job_id="x")
    await q.run(burst=True)

    assert plain.job_id != "mine"
    assert explicit.job_id == "x"
    assert sorted(calls, key=repr) == [
        ((), {"job_id": "mine"}),
        ((), {"job_id": "theirs"}),
    ]


async def test_arguments_must_be_json_serializable(make_queue, client):
    q = make_queue("datahub", tasks=[record])

    with pytest.raises(TypeError):
        await q.tasks["tests.test_enqueue.record"].enqueue(object())

    assert await client.xlen("valq:{datahub}:stream") == 0


async def test_enqueue_by_name_runs_registered_function(make_queue):
    producer = make_queue("datahub")
    consumer = make_queue("datahub", tasks=[record])

    enqueued = await producer.enqueue("tests.test_enqueue.record", 1, function="kwarg")
    await consumer.run(burst=True)

    assert enqueued.status == EnqueueStatus.ENQUEUED
    assert calls == [((1,), {"function": "kwarg"})]


async def test_enqueue_by_name_supports_job_id(make_queue):
    producer = make_queue("datahub")
    consumer = make_queue("datahub", tasks=[record])

    first = await producer.enqueue("tests.test_enqueue.record", 1, _job_id="x")
    second = await producer.enqueue("tests.test_enqueue.record", 2, _job_id="x")
    await consumer.run(burst=True)

    assert first == (EnqueueStatus.ENQUEUED, "x")
    assert second == (EnqueueStatus.DUPLICATE, "x")
    assert calls == [((1,), {})]


async def test_enqueue_accepts_a_task(make_queue):
    q = make_queue("datahub", tasks=[record])

    await q.enqueue(q.tasks["tests.test_enqueue.record"], 3)
    await q.run(burst=True)

    assert calls == [((3,), {})]
