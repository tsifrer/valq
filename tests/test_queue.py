import asyncio

import pytest

from valq import EnqueueStatus, Queue, Task, task

calls = []


@pytest.fixture(autouse=True)
def _reset_calls():
    calls.clear()


async def record(*args, **kwargs):
    calls.append((args, kwargs))


async def other(*args, **kwargs):
    calls.append(("other", args, kwargs))


def sync_fn():
    pass


async def test_enqueue_runs_task_with_args_and_kwargs(make_queue):
    q = make_queue("datahub")
    task = q.task(record)

    enqueued = await task.enqueue(1, "two", three=[3])
    await q.run(burst=True)

    assert enqueued.status == EnqueueStatus.ENQUEUED
    assert calls == [((1, "two"), {"three": [3]})]


async def test_decorator_registers_task(make_queue):
    q = make_queue("datahub")

    @q.task
    async def decorated(x):
        calls.append(x)

    await decorated.enqueue(5)
    await q.run(burst=True)

    assert calls == [5]


async def test_task_name_defaults_to_module_and_qualname(make_queue):
    q = make_queue()

    assert q.task(record).name == "tests.test_queue.record"
    assert q.task(other, name="custom").name == "custom"


async def test_queue_name_defaults_to_default():
    assert Queue().name == "default"


@pytest.mark.parametrize("name", ["", "a{b", "a}b"])
def test_queue_name_must_be_a_valid_hash_tag(name):
    with pytest.raises(ValueError, match="invalid queue name"):
        Queue(name)


async def test_registering_sync_function_raises(make_queue):
    q = make_queue()

    with pytest.raises(TypeError):
        q.task(sync_fn)
    with pytest.raises(TypeError):
        make_queue(tasks=[sync_fn])


async def test_registering_same_name_twice_raises(make_queue):
    q = make_queue()
    q.task(record)

    with pytest.raises(ValueError, match="already registered"):
        q.task(record)


async def test_plain_list_of_tasks_is_accepted(make_queue):
    q = make_queue("datahub", tasks=[record, other])

    await q.tasks["tests.test_queue.record"].enqueue(1)
    await q.tasks["tests.test_queue.other"].enqueue(2)
    await q.run(burst=True)

    assert sorted(calls, key=repr) == sorted(
        [((1,), {}), ("other", (2,), {})], key=repr
    )


async def test_list_accepts_task_objects(make_queue):
    q = make_queue()
    registered = Task(record)
    q.add_tasks([registered])

    assert q.tasks[registered.name] is registered
    assert registered.queue is q


async def test_module_level_task_is_bound_when_registered(make_queue):
    @task(name="standalone", job_timeout=2)
    async def standalone(x):
        calls.append(x)

    with pytest.raises(RuntimeError, match="not registered"):
        await standalone.enqueue(1)

    q = make_queue("datahub", tasks=[standalone])
    await standalone.enqueue(7)
    await q.run(burst=True)

    assert calls == [7]
    assert standalone.job_timeout_ms == 2000


async def test_task_registered_on_one_queue_is_rejected_by_another(make_queue):
    bound = make_queue("a").task(record)

    with pytest.raises(ValueError, match="belongs to queue"):
        make_queue("b", tasks=[bound])


async def test_every_key_uses_queue_hash_tag(make_queue, client):
    q = make_queue("datahub", tasks=[record])
    task = q.tasks["tests.test_queue.record"]

    await task.enqueue(1)
    queued_keys = {key.decode() async for key in client.scan_iter("*")}
    await q.run(burst=True)
    finished_keys = {key.decode() async for key in client.scan_iter("*")}

    assert queued_keys
    assert finished_keys
    assert all(key.startswith("valq:{datahub}:") for key in queued_keys)
    assert all(key.startswith("valq:{datahub}:") for key in finished_keys)


async def test_queues_with_different_names_are_isolated(make_queue, client):
    a = make_queue("a", tasks=[record])
    b = make_queue("b", tasks=[other])

    await a.tasks["tests.test_queue.record"].enqueue(1)
    _, job_b = await b.tasks["tests.test_queue.other"].enqueue(2)
    await a.run(burst=True)

    assert calls == [((1,), {})]
    assert await client.exists(f"valq:{{b}}:job:{job_b}")

    await b.run(burst=True)

    assert calls == [((1,), {}), ("other", (2,), {})]


async def test_finished_job_leaves_no_hash_and_is_acknowledged(make_queue, client):
    q = make_queue("datahub", tasks=[record])

    _, job_id = await q.tasks["tests.test_queue.record"].enqueue(1)
    assert await client.exists(f"valq:{{datahub}}:job:{job_id}")
    await q.run(burst=True)

    assert not await client.exists(f"valq:{{datahub}}:job:{job_id}")
    pending = await client.xpending("valq:{datahub}:stream", "valq")
    assert pending["pending"] == 0
    assert await client.xlen("valq:{datahub}:stream") == 0


async def test_queue_runs_one_worker_at_a_time(make_queue, background, until):
    q = make_queue("datahub")
    background(q)
    await until(lambda: asyncio.sleep(0, q._worker is not None))

    with pytest.raises(RuntimeError, match="already running"):
        await q.run(burst=True)


@pytest.mark.parametrize("timeout", [None, 0])
def test_job_timeout_must_be_positive(make_queue, timeout):
    with pytest.raises(ValueError, match="positive duration"):
        make_queue(job_timeout=timeout)


def test_task_timeout_must_be_positive(make_queue):
    with pytest.raises(ValueError, match="positive duration"):
        make_queue().task(record, job_timeout=0)
