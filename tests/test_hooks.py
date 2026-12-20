import asyncio
import logging
from contextlib import asynccontextmanager, contextmanager
from contextvars import ContextVar
from datetime import UTC, datetime, timedelta

import pytest

from valq import Cron, JobContext

events = []
seen = {}


@pytest.fixture(autouse=True)
def _reset():
    events.clear()
    seen.clear()


async def work(value):
    events.append(("task", value))
    return value * 2


async def boom():
    raise RuntimeError("boom")


async def sleepy():
    await asyncio.sleep(5)


@asynccontextmanager
async def lifespan(queue):
    events.append(("startup", queue.name))
    gauge = asyncio.create_task(asyncio.sleep(3600))
    try:
        yield
    finally:
        gauge.cancel()
        events.append(("shutdown", gauge.cancelled() or gauge.cancelling() > 0))


def recording(label):
    async def middleware(context, call_next):
        events.append((label, "before"))
        try:
            result = await call_next()
        except Exception as e:
            events.append((label, "error", repr(e)))
            raise
        events.append((label, "after", result))
        return result

    return middleware


async def test_lifespan_wraps_every_job_once_per_worker(make_queue):
    q = make_queue("datahub", tasks=[work], lifespan=lifespan, max_jobs=1)
    task = q.tasks["tests.test_hooks.work"]
    await task.enqueue(1)
    await task.enqueue(2)

    await q.run(burst=True)

    assert events == [
        ("startup", "datahub"),
        ("task", 1),
        ("task", 2),
        ("shutdown", True),
    ]


async def test_lifespan_exits_when_worker_is_cancelled(make_queue, until):
    q = make_queue("datahub", lifespan=lifespan)
    run = asyncio.create_task(q.run())
    await until(lambda: asyncio.sleep(0, bool(events)))

    run.cancel()
    with pytest.raises(asyncio.CancelledError):
        await run

    assert events == [("startup", "datahub"), ("shutdown", True)]


async def test_failing_lifespan_runs_no_jobs(make_queue):
    @asynccontextmanager
    async def failing(queue):
        raise RuntimeError("startup failed")
        yield

    q = make_queue("datahub", tasks=[work], lifespan=failing)
    await q.tasks["tests.test_hooks.work"].enqueue(1)

    with pytest.raises(RuntimeError, match="startup failed"):
        await q.run(burst=True)

    assert events == []
    assert q._worker is None


async def test_middlewares_run_in_declared_order(make_queue):
    q = make_queue(
        "datahub",
        tasks=[work],
        middleware=[recording("outer"), recording("inner")],
    )
    await q.tasks["tests.test_hooks.work"].enqueue(3)

    await q.run(burst=True)

    assert events == [
        ("outer", "before"),
        ("inner", "before"),
        ("task", 3),
        ("inner", "after", 6),
        ("outer", "after", 6),
    ]


async def test_middleware_sees_task_exception(make_queue, client):
    q = make_queue("datahub", tasks=[boom], middleware=[recording("mw")])
    _, job_id = await q.tasks["tests.test_hooks.boom"].enqueue()

    await q.run(burst=True)

    assert events == [("mw", "before"), ("mw", "error", "RuntimeError('boom')")]
    assert not await client.exists(f"valq:{{datahub}}:job:{job_id}")


async def test_middleware_sees_job_timeout(make_queue):
    q = make_queue("datahub", middleware=[recording("mw")])
    q.task(sleepy, job_timeout=0.05)
    await q.enqueue("tests.test_hooks.sleepy")

    await q.run(burst=True)

    assert events[1][:2] == ("mw", "error")
    assert events[1][2].startswith("JobTimeout(")


async def test_middleware_times_a_timed_out_job(make_queue):
    async def timer(context, call_next):
        loop = asyncio.get_running_loop()
        began = loop.time()
        try:
            return await call_next()
        finally:
            seen[context.name] = loop.time() - began

    q = make_queue("datahub", middleware=[timer])
    q.task(sleepy, job_timeout=0.1)
    await q.enqueue("tests.test_hooks.sleepy")

    await q.run(burst=True)

    assert seen["tests.test_hooks.sleepy"] >= 0.1


async def test_middleware_sees_job_context(make_queue):
    async def capture(context, call_next):
        seen.setdefault("contexts", []).append(context)
        return await call_next()

    q = make_queue(
        "datahub",
        tasks=[work],
        crons=[Cron(boom, "0 0 1 1 *", run_at_startup=True, name="yearly")],
        middleware=[capture],
    )
    await q.tasks["tests.test_hooks.work"].enqueue(5, _job_id="x")

    await q.run(burst=True)

    by_name = {context.name: context for context in seen["contexts"]}
    plain = by_name["tests.test_hooks.work"]
    cron = by_name["yearly"]
    assert isinstance(plain, JobContext)
    assert plain[:5] == ("x", "tests.test_hooks.work", [5], {}, None)
    assert abs(datetime.now(UTC) - plain.enqueued_at) < timedelta(seconds=5)
    assert cron.cron == "yearly"
    assert cron.id == "cron:yearly"


async def test_job_with_a_cron_like_id_is_not_a_cron_run(make_queue):
    async def capture(context, call_next):
        seen.setdefault("contexts", []).append(context)
        return await call_next()

    q = make_queue("datahub", tasks=[work], middleware=[capture])
    await q.tasks["tests.test_hooks.work"].enqueue(1, _job_id="cron:fake")

    await q.run(burst=True)

    assert [context.cron for context in seen["contexts"]] == [None]


async def test_task_receives_only_its_own_arguments(make_queue):
    q = make_queue("datahub", tasks=[work])
    await q.tasks["tests.test_hooks.work"].enqueue(value=4)

    await q.run(burst=True)

    assert ("task", 4) in events


async def test_job_logs_carry_job_fields(make_queue, caplog):
    async def explode():
        raise RuntimeError("boom")

    q = make_queue(
        "datahub",
        crons=[Cron(explode, "0 0 1 1 *", run_at_startup=True, name="yearly")],
    )

    with caplog.at_level(logging.INFO, logger="valq.worker"):
        await q.run(burst=True)

    [failed] = [r for r in caplog.records if r.getMessage().endswith("failed")]
    assert failed.valq_queue == "datahub"
    assert failed.valq_job_id == "cron:yearly"
    assert failed.valq_task == "yearly"
    assert failed.valq_cron == "yearly"


@pytest.mark.parametrize("fn", [work, boom])
async def test_job_scope_includes_middleware_and_worker_logging(make_queue, caplog, fn):
    current = ContextVar("job", default=None)

    @contextmanager
    def job_scope(context):
        token = current.set(context)
        try:
            yield
        finally:
            current.reset(token)
            events.append("exit")

    async def middleware(context, call_next):
        assert current.get() is context
        events.append("middleware")
        return await call_next()

    def record_job(record):
        if getattr(record, "valq_task", None):
            events.append((record.valq_task, current.get(), record.levelname))
        return True

    q = make_queue(tasks=[fn], middleware=[middleware], job_scope=job_scope)
    task = next(iter(q.tasks.values()))
    job = await task.enqueue(1) if fn is work else await task.enqueue()
    with (
        caplog.at_level(logging.INFO, logger="valq.worker"),
        caplog.filtering(record_job),
    ):
        await q.run(burst=True)

    assert events[0] == "middleware"
    name, context, level = events[-2]
    assert context.id == job.job_id
    assert context.name == name == task.name
    assert level == ("INFO" if fn is work else "ERROR")
    assert events[-1] == "exit"
