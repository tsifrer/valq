import asyncio
import logging
from contextlib import suppress
from datetime import UTC, datetime

import pytest

from valq import Cron
from valq.worker import Worker

NAME = "tests.test_cron.record"
JOB = f"valq:{{datahub}}:job:cron:{NAME}"
LAST = "valq:{datahub}:cron-last"
STREAM = "valq:{datahub}:stream"

runs = []


async def record():
    pass


async def capture(context, call_next):
    runs.append(context.id)
    return await call_next()


async def other():
    pass


class FakeClock:
    def __init__(self, now):
        self.now = now

    def __call__(self):
        return self.now

    def set(self, *args):
        self.now = datetime(2026, 1, 1, *args, tzinfo=UTC)


@pytest.fixture(autouse=True)
def _reset():
    runs.clear()


@pytest.fixture
def clock():
    return FakeClock(datetime(2026, 1, 1, 0, 0, 30, tzinfo=UTC))


@pytest.fixture
def replica(make_queue, clock):
    def make(*crons, **worker_options):
        q = make_queue(
            "datahub",
            crons=crons or [Cron(record, "* * * * *")],
            middleware=[capture],
        )
        return Worker(q, clock=clock, **worker_options)

    return make


def at(*args):
    return datetime(2026, 1, 1, *args, tzinfo=UTC)


async def last_scheduled(client, name=NAME):
    value = await client.hget(LAST, name)
    return datetime.fromtimestamp(int(value) / 1000, UTC)


RUN = f"cron:{NAME}"


async def test_each_tick_produces_one_run_across_workers(replica, clock, client):
    workers = [replica() for _ in range(3)]
    for worker in workers:
        await worker.crons.tick()

    clock.set(0, 1, 5)
    await asyncio.gather(*(worker.crons.tick() for worker in workers))
    await workers[0].run(burst=True)

    assert runs == [RUN]
    assert await last_scheduled(client) == at(0, 1)


async def test_same_tick_on_another_worker_is_not_reported_as_still_running(
    replica, clock, caplog
):
    first, second = replica(), replica()
    await first.crons.tick()
    await second.crons.tick()

    clock.set(0, 1, 1)
    with caplog.at_level(logging.DEBUG, logger="valq.cron"):
        await first.crons.tick()
        await second.crons.tick()

    assert "the previous run is still going" not in caplog.text
    assert "00:01:00+00:00 run: another worker already enqueued it" in caplog.text


async def test_next_tick_while_previous_run_is_queued_reports_still_running(
    replica, clock, caplog
):
    worker = replica()
    await worker.crons.tick()

    clock.set(0, 1, 1)
    await worker.crons.tick()
    clock.set(0, 2, 1)
    with caplog.at_level(logging.INFO, logger="valq.cron"):
        await worker.crons.tick()

    assert "00:02:00+00:00 run: the previous run is still going" in caplog.text


async def test_late_replica_does_not_rerun_a_finished_tick(replica, clock):
    early, late = replica(), replica()
    await early.crons.tick()
    await late.crons.tick()

    clock.set(0, 1, 1)
    await early.crons.tick()
    await early.run(burst=True)
    clock.set(0, 1, 20)
    await late.crons.tick()
    await late.run(burst=True)

    assert runs == [RUN]


async def test_removed_cron_stops_firing_and_leaves_no_job(
    make_queue, replica, clock, client
):
    worker = replica()
    await worker.crons.tick()
    clock.set(0, 1, 1)
    await worker.run(burst=True)

    redeployed = Worker(make_queue("datahub", tasks=[other]), clock=clock)
    await redeployed.crons.tick()
    clock.set(0, 2, 1)
    await redeployed.crons.tick()
    await redeployed.run(burst=True)

    assert runs == [RUN]
    assert await client.keys("valq:{datahub}:job:*") == []


async def test_tick_is_skipped_while_previous_run_is_queued(replica, clock, client):
    worker = replica()
    await worker.crons.tick()

    clock.set(0, 1, 1)
    await worker.crons.tick()
    clock.set(0, 2, 1)
    await worker.crons.tick()
    await worker.run(burst=True)
    clock.set(0, 3, 1)
    await worker.crons.tick()
    await worker.run(burst=True)

    assert runs == [RUN, RUN]
    assert await last_scheduled(client) == at(0, 3)


async def test_cron_is_never_queued_twice(replica, clock, client):
    worker = replica()
    await worker.crons.tick()

    clock.set(0, 1, 1)
    await worker.crons.tick()
    clock.set(0, 2, 1)
    await worker.crons.tick()

    assert await client.xlen(STREAM) == 1
    assert await client.exists(JOB)


async def test_run_waiting_past_its_timeout_still_blocks_the_next_tick(
    replica, clock, client
):
    worker = replica(Cron(record, "* * * * *", job_timeout=10))
    await worker.crons.tick()

    clock.set(0, 1, 1)
    await worker.crons.tick()
    clock.set(0, 30, 1)
    await worker.crons.tick()

    assert await client.xlen(STREAM) == 1
    assert await last_scheduled(client) == at(0, 1)


async def test_cron_job_has_no_expiry(replica, clock, client):
    worker = replica()
    await worker.crons.tick()

    clock.set(0, 1, 1)
    await worker.crons.tick()

    assert await client.pttl(JOB) == -1
    assert await client.pttl(LAST) == -1


async def test_finished_run_frees_the_next_tick(replica, clock, client):
    worker = replica()
    await worker.crons.tick()
    clock.set(0, 1, 1)
    await worker.crons.tick()

    assert await client.exists(JOB)
    await worker.run(burst=True)
    assert not await client.exists(JOB)


async def test_cron_schedule_can_name_the_second(replica, clock, client):
    worker = replica(Cron(record, "* * * * * 20"))
    await worker.crons.tick()

    clock.set(0, 1, 5)
    await worker.crons.tick()
    clock.set(0, 1, 21)
    await worker.crons.tick()
    await worker.run(burst=True)

    assert runs == [RUN]
    assert await last_scheduled(client) == at(0, 1, 20)


async def test_missed_ticks_are_not_caught_up(replica, clock, client):
    worker = replica()
    await worker.crons.tick()

    clock.set(0, 10, 20)
    await worker.crons.tick()
    await worker.run(burst=True)

    assert runs == [RUN]
    assert await last_scheduled(client) == at(0, 10)


async def test_late_tick_still_runs(replica, clock, client):
    worker = replica(Cron(record, "0 * * * *"))
    await worker.crons.tick()

    clock.set(2, 30)
    await worker.crons.tick()
    await worker.run(burst=True)

    assert runs == [RUN]
    assert await last_scheduled(client) == at(2, 0)


async def test_worker_started_after_tick_does_not_run_it(replica, clock):
    clock.set(0, 1, 10)
    worker = replica()

    await worker.run(burst=True)

    assert runs == []


async def test_run_at_startup_fires_once_on_start(replica, clock, client):
    worker = replica(Cron(record, "0 0 1 1 *", run_at_startup=True))

    await worker.crons.tick()
    await worker.crons.tick()
    await worker.run(burst=True)

    assert runs == [RUN]
    assert await last_scheduled(client) == clock.now


async def test_blocking_worker_fires_ticks_from_the_clock(replica, clock):
    worker = replica(block_ms=50)
    run = asyncio.create_task(worker.run())
    await asyncio.sleep(0.05)

    clock.set(0, 1, 1)
    for _ in range(60):
        if runs:
            break
        await asyncio.sleep(0.05)
    run.cancel()
    with suppress(asyncio.CancelledError):
        await run

    assert runs == [RUN]


def test_cron_decorator_registers_task_and_cron(make_queue):
    q = make_queue("datahub")

    task = q.cron("*/5 * * * *", job_timeout=5)(record)

    assert q.tasks[NAME] is task
    assert q.crons[NAME].schedule == "*/5 * * * *"
    assert task.job_timeout_ms == 5000


def test_invalid_schedule_is_rejected():
    with pytest.raises(ValueError, match="schedule"):
        Cron(record, "every minute")


def test_cron_without_a_timeout_uses_the_queue_job_timeout(make_queue):
    q = make_queue("datahub", job_timeout=7, crons=[Cron(record, "* * * * *")])

    assert q.tasks[NAME].job_timeout_ms == 7000


def test_duplicate_cron_is_rejected(make_queue):
    q = make_queue("datahub", crons=[Cron(record, "* * * * *")])

    with pytest.raises(ValueError, match="already registered"):
        q.add_cron(Cron(record, "*/5 * * * *"))


def test_cron_name_defaults_to_task_name():
    assert Cron(record, "* * * * *").name == NAME
    assert Cron(record, "* * * * *", name="nightly").name == "nightly"


async def test_burst_runs_fire_ticks_as_the_clock_advances(replica, clock):
    worker = replica()

    await worker.run(burst=True)
    clock.set(0, 1, 1)
    await worker.run(burst=True)

    assert runs == [RUN]


def test_cron_list_and_decorator_combine(make_queue):
    q = make_queue("datahub", crons=[Cron(record, "* * * * *")])

    q.cron("0 * * * *")(other)

    assert set(q.crons) == {NAME, "tests.test_cron.other"}
    assert set(q.tasks) == {NAME, "tests.test_cron.other"}
