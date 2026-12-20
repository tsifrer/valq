import inspect
import logging
import uuid
from collections import namedtuple
from enum import StrEnum

from .cron import Cron
from .storage import Keys, Storage
from .utils import encode_payload, qualified_name, timeout_ms, to_ms
from .worker import Worker

DEFAULT_URL = "valkey://localhost:6379/0"
DEFAULT_JOB_TIMEOUT = 300
DEFAULT_MAX_JOBS = 10
DEFAULT_GRACEFUL_TIMEOUT = 100

logger = logging.getLogger("valq.queue")


class EnqueueStatus(StrEnum):
    ENQUEUED = "enqueued"
    DUPLICATE = "duplicate"
    DISABLED = "disabled"


Enqueued = namedtuple("Enqueued", ["status", "job_id"])


class Task:
    def __init__(self, fn, *, name=None, job_timeout=None, queue=None):
        if not inspect.iscoroutinefunction(fn):
            raise TypeError(f"{fn!r} is not an async function")
        self.fn = fn
        self.name = name or qualified_name(fn)
        self.own_job_timeout_ms = (
            None if job_timeout is None else timeout_ms("job_timeout", job_timeout)
        )
        self.queue = queue

    @property
    def job_timeout_ms(self):
        return self.own_job_timeout_ms or self._bound_queue().job_timeout_ms

    def __call__(self, *args, **kwargs):
        return self.fn(*args, **kwargs)

    async def enqueue(self, *args, _job_id=None, **kwargs):
        return await self._bound_queue().enqueue(
            self.name, *args, _job_id=_job_id, **kwargs
        )

    def _bound_queue(self):
        if self.queue is None:
            raise RuntimeError(f"{self!r} is not registered with a queue")
        return self.queue

    def __repr__(self):
        return f"<Task {self.name}>"


def task(fn=None, **options):
    if fn is None:
        return lambda fn: task(fn, **options)
    return Task(fn, **options)


def function_name(function):
    return function.name if isinstance(function, Task) else function


QueueStats = namedtuple("QueueStats", ["ready", "running"])


class Queue:
    def __init__(
        self,
        name="default",
        *,
        url=DEFAULT_URL,
        tasks=(),
        crons=(),
        middleware=(),
        job_scope=None,
        lifespan=None,
        on_task_state_change=None,
        job_timeout=DEFAULT_JOB_TIMEOUT,
        max_jobs=DEFAULT_MAX_JOBS,
        graceful_timeout=DEFAULT_GRACEFUL_TIMEOUT,
    ):
        self.name = name
        self.keys = Keys(name)
        self.url = url
        self.middleware = list(middleware)
        self.job_scope = job_scope
        self.lifespan = lifespan
        if on_task_state_change is not None and not inspect.iscoroutinefunction(
            on_task_state_change
        ):
            raise TypeError(f"{on_task_state_change!r} is not an async function")
        self.on_task_state_change = on_task_state_change
        self.job_timeout_ms = timeout_ms("job_timeout", job_timeout)
        self.max_jobs = max_jobs
        self.graceful_timeout_ms = to_ms("graceful_timeout", graceful_timeout)
        self.tasks = {}
        self.crons = {}
        self._storage = None
        self._worker = None
        self.add_tasks(tasks)
        self.add_crons(crons)

    @property
    def storage(self):
        if self._storage is None:
            self._storage = Storage(self.keys, self.url)
        return self._storage

    def task(self, fn=None, **options):
        if fn is None:
            return lambda fn: self.task(fn, **options)
        return self._register(Task(fn, **options))

    def cron(self, schedule, **options):
        return lambda fn: self.add_cron(Cron(fn, schedule, **options))

    def add_crons(self, crons):
        for cron in crons:
            self.add_cron(cron)

    def add_cron(self, cron):
        if cron.name in self.crons:
            raise ValueError(f"a cron named {cron.name!r} is already registered")
        task = self.task(cron.fn, name=cron.name, job_timeout=cron.job_timeout)
        self.crons[cron.name] = cron
        return task

    def add_tasks(self, tasks):
        for task in tasks:
            if isinstance(task, Task):
                self._register(task)
            else:
                self.task(task)

    def _register(self, task):
        if task.queue not in (None, self):
            raise ValueError(f"{task!r} belongs to queue {task.queue.name!r}")
        if task.name in self.tasks:
            raise ValueError(f"a task named {task.name!r} is already registered")
        task.queue = self
        self.tasks[task.name] = task
        return task

    async def enqueue(self, function, /, *args, _job_id=None, **kwargs):
        function = function_name(function)
        job_id = uuid.uuid4().hex if _job_id is None else _job_id
        payload = encode_payload(args, kwargs)
        status = EnqueueStatus(await self.storage.enqueue(job_id, function, payload))
        if status == EnqueueStatus.DISABLED:
            logger.info("%s is disabled, not enqueueing job %s", function, job_id)
        return Enqueued(status, job_id)

    async def disable(self, function):
        name = function_name(function)
        if name not in self.tasks:
            raise ValueError(f"no task named {name!r} on queue {self.name!r}")
        disabled = await self.storage.disable(name)
        if disabled:
            logger.info("disabled %s on queue %s", name, self.name)
            await self._notify_state_change(name, enabled=False)
        return disabled

    async def enable(self, function):
        name = function_name(function)
        enabled = await self.storage.enable(name)
        if enabled:
            logger.info("enabled %s on queue %s", name, self.name)
            await self._notify_state_change(name, enabled=True)
        return enabled

    async def _notify_state_change(self, name, enabled):
        if self.on_task_state_change is None:
            return
        try:
            await self.on_task_state_change(self, name, enabled)
        except Exception:
            logger.exception(
                "on_task_state_change failed for %s on queue %s", name, self.name
            )

    async def disabled(self):
        return await self.storage.disabled()

    async def stats(self):
        return QueueStats(*await self.storage.stats())

    async def run(self, burst=False):
        await Worker(self).run(burst=burst)

    def stop(self, immediate=False):
        if self._worker is not None:
            self._worker.stop(immediate=immediate)

    async def close(self):
        if self._storage is not None:
            await self._storage.close()
            self._storage = None

    def __repr__(self):
        return f"<Queue {self.name}>"
