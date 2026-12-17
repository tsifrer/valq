import asyncio
import logging
from datetime import UTC, datetime

import pytest

from valq import Cron, EnqueueStatus, Queue
from valq.worker import Worker

DISABLED = "valq:{datahub}:disabled"
SLOW = "tests.test_disable.slow"
WORK = "tests.test_disable.work"

ran = []
queues = {}


async def slow():
    ran.append("slow")
    await asyncio.sleep(0.3)


async def work():
    ran.append("work")


async def enqueue_follow_up():
    ran.append(await queues["datahub"].enqueue(SLOW))


@pytest.fixture(autouse=True)
def _reset():
    ran.clear()
    queues.clear()


async def test_disable_drops_waiting_jobs_and_lets_the_running_one_finish(
    make_queue, background, until, job_status
):
    q = make_queue("datahub", tasks=[slow, work], max_jobs=1)
    _, running = await q.tasks[SLOW].enqueue()
    background(q)
    await until(lambda: has_status(job_status, q, running, "running"))
    _, queued = await q.tasks[SLOW].enqueue()
    _, other = await q.tasks[WORK].enqueue()

    assert await q.disable(q.tasks[SLOW]) is True

    await until(lambda: has_status(job_status, q, other, None))
    assert ran == ["slow", "work"]
    assert await job_status(q, queued) is None
    assert await job_status(q, running) is None


async def test_jobs_waiting_while_disabled_run_if_enabled_in_time(
    make_queue, job_status
):
    q = make_queue("datahub", tasks=[work])
    _, before = await q.tasks[WORK].enqueue()
    await q.disable(WORK)
    await q.enable(WORK)
    _, after = await q.tasks[WORK].enqueue()

    await q.run(burst=True)

    assert ran == ["work", "work"]
    assert await job_status(q, before) is None
    assert await job_status(q, after) is None


async def test_disabling_an_unknown_function_raises(make_queue, client):
    q = make_queue("datahub", tasks=[work])

    with pytest.raises(ValueError, match="no task named 'typo'"):
        await q.disable("typo")
    assert await q.disabled() == []


async def test_disabled_cron_does_not_fire_until_enabled(make_queue):
    now = datetime(2026, 1, 1, 0, 0, 30, tzinfo=UTC)
    q = make_queue("datahub", crons=[Cron(work, "* * * * *")])
    worker = Worker(q, clock=lambda: now)
    await worker.crons.tick()

    await q.disable(WORK)
    now = datetime(2026, 1, 1, 0, 1, 5, tzinfo=UTC)
    await worker.run(burst=True)
    assert ran == []

    assert await q.enable(WORK) is True
    now = datetime(2026, 1, 1, 0, 2, 5, tzinfo=UTC)
    await worker.run(burst=True)
    assert ran == ["work"]


async def test_enqueueing_a_disabled_function_reports_it_and_logs(
    make_queue, client, caplog
):
    q = make_queue("datahub", tasks=[slow])
    await q.disable(SLOW)

    with caplog.at_level(logging.INFO, logger="valq.queue"):
        status, job_id = await q.tasks[SLOW].enqueue()

    assert status == EnqueueStatus.DISABLED
    assert not await client.exists(f"valq:{{datahub}}:job:{job_id}")
    assert f"{SLOW} is disabled" in caplog.text


async def test_task_enqueueing_a_disabled_function_keeps_going(make_queue):
    q = make_queue("datahub", tasks=[slow, enqueue_follow_up])
    queues["datahub"] = q
    await q.disable(SLOW)
    await q.enqueue("tests.test_disable.enqueue_follow_up")

    await q.run(burst=True)

    assert [result.status for result in ran] == [EnqueueStatus.DISABLED]


async def test_job_of_a_function_disabled_after_it_was_queued_never_runs(
    make_queue, client, job_status
):
    q = make_queue("datahub", tasks=[work])
    _, job_id = await q.tasks[WORK].enqueue()
    await client.sadd(DISABLED, WORK)

    await q.run(burst=True)

    assert ran == []
    assert await job_status(q, job_id) is None


async def test_disabled_lists_functions_and_enable_reports_change(make_queue):
    q = make_queue("datahub", tasks=[slow, work])

    await q.disable(WORK)
    await q.disable(SLOW)

    assert await q.disabled() == [SLOW, WORK]
    assert await q.disable(WORK) is False
    assert await q.enable(WORK) is True
    assert await q.enable(WORK) is False
    assert await q.disabled() == [SLOW]


async def has_status(job_status, queue, job_id, status):
    return await job_status(queue, job_id) == status


@pytest.fixture
def changes():
    seen = []

    async def record(queue, task_name, enabled):
        seen.append((queue.name, task_name, enabled, await queue.disabled()))

    return seen, record


async def test_state_changes_call_the_callback_once_each(make_queue, changes):
    seen, record = changes
    q = make_queue("datahub", tasks=[work], on_task_state_change=record)

    assert await q.disable(WORK) is True
    assert await q.disable(WORK) is False
    assert await q.enable(WORK) is True
    assert await q.enable(WORK) is False

    assert seen == [
        ("datahub", WORK, False, [WORK]),
        ("datahub", WORK, True, []),
    ]


async def test_failed_operations_do_not_call_the_callback(make_queue, changes):
    seen, record = changes
    q = make_queue("datahub", tasks=[work], on_task_state_change=record)

    with pytest.raises(ValueError, match="no task named 'typo'"):
        await q.disable("typo")
    assert await q.enable("typo") is False

    assert seen == []


async def test_callback_failures_are_logged_and_keep_the_result(make_queue, caplog):
    async def broken(queue, task_name, enabled):
        raise RuntimeError("webhook down")

    q = make_queue("datahub", tasks=[work], on_task_state_change=broken)

    with caplog.at_level(logging.ERROR, logger="valq.queue"):
        assert await q.disable(WORK) is True
        assert await q.enable(WORK) is True

    assert await q.disabled() == []
    failures = [r for r in caplog.records if "on_task_state_change failed" in r.message]
    assert len(failures) == 2
    assert failures[0].exc_info[1].args == ("webhook down",)


def test_sync_callbacks_are_rejected():
    with pytest.raises(TypeError, match="is not an async function"):
        Queue("datahub", on_task_state_change=lambda queue, name, enabled: None)
