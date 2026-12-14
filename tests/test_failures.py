import asyncio
import logging

import pytest

from valq import JobTimeout

calls = []
errors = []


@pytest.fixture(autouse=True)
def _reset():
    calls.clear()
    errors.clear()


async def watch(context, call_next):
    try:
        return await call_next()
    except Exception as e:
        errors.append((context.name, type(e)))
        raise


async def sleepy():
    calls.append("sleepy")
    await asyncio.sleep(5)


async def quick():
    calls.append("quick")
    return "quick"


async def boom():
    calls.append("boom")
    raise RuntimeError("boom")


async def own_timeout():
    raise TimeoutError("raised by the task")


@pytest.fixture
def make(make_queue):
    def make(**kwargs):
        return make_queue("datahub", middleware=[watch], **kwargs)

    return make


async def test_expired_job_fails_with_job_timeout_and_others_still_run(make, caplog):
    q = make()
    slow = q.task(sleepy, job_timeout=0.1)
    fast = q.task(quick)

    await slow.enqueue()
    await fast.enqueue()
    with caplog.at_level(logging.ERROR, logger="valq.worker"):
        await q.run(burst=True)

    assert errors == [(slow.name, JobTimeout)]
    assert sorted(calls) == ["quick", "sleepy"]
    assert "timed out after 0.1s" in caplog.text


async def test_task_raising_its_own_timeout_error_is_not_a_job_timeout(make):
    q = make()
    task = q.task(own_timeout, job_timeout=5)
    await task.enqueue()

    await q.run(burst=True)

    assert errors == [(task.name, TimeoutError)]


def test_job_timeout_defaults_to_300s_and_is_overridable(make_queue):
    q = make_queue("datahub")
    default = q.task(quick)
    custom = q.task(sleepy, job_timeout=10)

    assert default.job_timeout_ms == 300_000
    assert custom.job_timeout_ms == 10_000
    assert (
        make_queue("other", job_timeout=30, tasks=[sleepy])
        .tasks[custom.name]
        .job_timeout_ms
        == 30_000
    )


async def test_raising_job_runs_once_and_is_dropped(make, client, caplog):
    q = make()
    _, job_id = await q.task(boom).enqueue()

    with caplog.at_level(logging.ERROR, logger="valq.worker"):
        await q.run(burst=True)
    await q.run(burst=True)

    assert calls == ["boom"]
    assert f"job {job_id} tests.test_failures.boom failed" in caplog.text
    assert not await client.exists(f"valq:{{datahub}}:job:{job_id}")
    pending = await client.xpending("valq:{datahub}:stream", "valq")
    assert pending["pending"] == 0


async def test_unknown_function_is_logged_and_dropped(make, client, caplog):
    producer = make()
    consumer = make()
    _, job_id = await producer.task(boom).enqueue()

    with caplog.at_level(logging.ERROR, logger="valq.worker"):
        await consumer.run(burst=True)

    assert calls == []
    assert errors == []
    assert "unknown function tests.test_failures.boom" in caplog.text
    assert not await client.exists(f"valq:{{datahub}}:job:{job_id}")


async def test_undecodable_payload_is_logged_and_dropped(make, client, caplog):
    q = make()
    job_id = "bad"
    await q.storage.enqueue(job_id, q.task(quick).name, b"\x80not json")

    with caplog.at_level(logging.ERROR, logger="valq.worker"):
        await q.run(burst=True)

    assert calls == []
    assert "payload cannot be decoded" in caplog.text
    assert not await client.exists(f"valq:{{datahub}}:job:{job_id}")
