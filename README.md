# valq

Asyncio job queues and cron for Python, built on Valkey

## Quick start

```python
# app.py
from valq import Queue

queue = Queue("emails", url="valkey://localhost:6379/0")


@queue.task
async def send_welcome(user_id): ...


@queue.cron("0 9 * * *")
async def daily_digest(): ...
```

Enqueue jobs from anywhere that can import the queue:

```python
await send_welcome.enqueue(42)
```

Run a worker:

```sh
valq worker app:queue
```

## Tasks

Tasks must be `async` functions. A task is named `module.qualname` unless you
pass `name=`, and enqueueing stores that name, so keep it stable across deploys.

```python
@queue.task(name="welcome", job_timeout=30)
async def send_welcome(user_id): ...
```

Plain async functions can also be registered up front with
`Queue("emails", tasks=[fn, ...])`, and crons with `crons=[Cron(fn, "0 9 * * *")]`.

When task modules can't import the queue, for example because the queue is
built from them, decorate with `valq.task` instead. The task is bound to the
queue it is registered with, and can then enqueue itself:

```python
import valq


@valq.task(job_timeout=30)
async def send_welcome(user_id): ...


queue = Queue("emails", tasks=[send_welcome])
await send_welcome.enqueue(42)
```

`enqueue` returns `Enqueued(status, job_id)`. `status` is an `EnqueueStatus`:

- `ENQUEUED`: the job was added.
- `DUPLICATE`: a job with the same `_job_id` is already queued or running.
- `DISABLED`: the task is disabled (see below), so nothing was added.

Pass `_job_id="..."` to deduplicate jobs. You can also enqueue by name with
`queue.enqueue("welcome", 42)`.

Arguments are stored as JSON. A job that fails or times out is logged and
dropped: there are no retries.

## Cron

```python
@queue.cron("*/5 * * * *", run_at_startup=True, job_timeout=60)
async def refresh(): ...
```

Schedules are evaluated in UTC and checked every second, so a run can start up
to a second after it is due. Each run is enqueued once, however many workers
are running. If a run is still going when the next one is due, the next run is
skipped. A cron also registers as a task, so it can be enqueued by hand.

## Timeouts

`job_timeout` on the queue (default 300 seconds) applies to every task without
its own `job_timeout`. Timeouts take seconds or a `timedelta`. A job that runs too
long raises `valq.JobTimeout`.

## Lost workers

Each worker refreshes a heartbeat every 10 seconds, which expires after 60.
Workers check for lost workers every 10 seconds, and once a worker's heartbeat
has expired they drop every job it held. Jobs are never run again, so the next
cron run or a new enqueue takes over.

A job a worker has read counts as running, and on SIGTERM it gets the same grace
period as the others. A stopping worker deletes its heartbeat, so if a job
arrived just as the worker stopped reading, the next worker drops it.

A worker also drops its own jobs that it no longer runs, for example when
finishing a job failed, so a job key can't be left behind to block its next run.

Code that blocks the event loop also stops the heartbeat. A worker logs a
warning when its loop was blocked for 5 seconds or more. If it blocks for more
than 60 seconds, other workers treat the worker as lost and drop its jobs. Jobs
it had read but not called yet are skipped once it resumes, but the ones already
running keep going and can be enqueued again, so two runs can overlap.

## Workers

```sh
valq worker app:queue [--burst] [-v]
```

- `--burst` exits once the queue is empty.
- `max_jobs` on the queue sets how many jobs run at once (default 10).
- On the first SIGTERM the worker stops taking jobs and gives running jobs
  `graceful_timeout` seconds (default 100) to finish, then cancels them.
  A second SIGTERM, or SIGINT, cancels them straight away.

From Python, `await queue.run(burst=False)` runs a worker and `queue.stop()`
stops it.

The Valkey client retries commands that fail with connection errors or
timeouts, up to 5 times with backoff. If reading jobs still fails, the worker
logs the error and tries again a second later, and recreates its consumer group
if Valkey lost it. A cron run that fails to enqueue is retried on the next tick.

An idle worker waits for new jobs with a blocking read of up to 5 seconds, so
valq sets the Valkey client's socket timeout to 10 seconds. A `socket_timeout` in
the URL overrides it: keep it above 5 seconds, or idle workers will crash.

## Middleware and lifespan

```python
from contextlib import asynccontextmanager


async def log_jobs(context, call_next):
    print(context.id, context.name, context.args, context.kwargs)
    print(context.cron, context.enqueued_at)
    return await call_next()


@asynccontextmanager
async def lifespan(queue):
    yield


queue = Queue("emails", middleware=[log_jobs], lifespan=lifespan)
```

Middleware wraps every job, with the first one outermost. `context` is a
`JobContext`. Its `cron` is the cron's name for cron runs, otherwise `None`, and
`enqueued_at` is when the job was enqueued, as a UTC `datetime` from the Valkey
server's clock.

Pass a synchronous context manager factory as `Queue(job_scope=...)` to bind
per-job logging or tracing state. Valq calls it with the same `JobContext`
before starting middleware and exits it after logging success, failure or
shutdown cancellation. The worker handles task exceptions inside the scope.
Jobs dropped before execution never enter it.

`lifespan` wraps the whole worker run.

## Logging

Log records about a job carry `valq_queue`, `valq_job_id`, `valq_task` and
`valq_cron` as attributes, so log handlers and error trackers can index them.

## Disabling tasks

Disabling a task rejects new jobs until it is enabled again. Jobs that were
already waiting are dropped when a worker reaches them while the task is still
disabled; if it has been enabled again by then, they run. Jobs that are running
finish. `queue.stats()` counts waiting jobs of a disabled task as ready until a
worker reaches them.

```python
await queue.disable(send_welcome)
await queue.enable(send_welcome)
await queue.disabled()
```

```sh
valq disable app:queue app.send_welcome
valq enable app:queue app.send_welcome
valq disabled app:queue
```

`disable` refuses names that aren't registered on the queue, and so does
`queue.disable`. `enable` accepts any name, so a renamed task can still be
cleared.

Pass `on_task_state_change` to be told when a task is disabled or enabled, by
the CLI or the Python API:

```python
async def notify(queue, task_name, enabled): ...


queue = Queue("emails", on_task_state_change=notify)
```

It is awaited only when the state actually changes, before the queue is closed,
so it can still use `queue`. If it raises, the error is logged and the disable or
enable still succeeds.

## Stats

```python
stats = await queue.stats()
stats.ready, stats.running
```

## Acknowledgments

Inspired by [python-arq/arq](https://github.com/python-arq/arq).
