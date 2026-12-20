import asyncio
import contextlib
import logging
import secrets
import signal
import time
from collections import namedtuple
from datetime import UTC, datetime
from functools import partial

from valkey.exceptions import ResponseError

from .cron import CronScheduler
from .storage import READ_BLOCK_MS, RETRY_ERRORS
from .utils import PayloadError, decode_payload

logger = logging.getLogger("valq.worker")

CRON_POLL_S = 1
LOST_CHECK_S = 10
HEARTBEAT_S = 10
HEARTBEAT_TTL_MS = 60_000
STALL_WARNING_S = 5
STALL_CHECK_S = 1
READ_RETRY_S = 1

JobContext = namedtuple(
    "JobContext", ["id", "name", "args", "kwargs", "cron", "enqueued_at"]
)


class JobTimeout(Exception):
    pass


class Worker:
    def __init__(
        self,
        queue,
        *,
        block_ms=READ_BLOCK_MS,
        clock=None,
        handle_signals=True,
    ):
        self.queue = queue
        self.crons = CronScheduler(queue, clock or partial(datetime.now, UTC))
        self.id = secrets.token_hex(8)
        self.max_jobs = queue.max_jobs
        self.graceful_timeout = queue.graceful_timeout_ms / 1000
        self.block_ms = block_ms
        self.handle_signals = handle_signals
        self.running = set()
        self.held = set()
        self.calls = {}
        self.stopping = False
        self.terminating = False
        self._immediate = asyncio.Event()
        self._reader = None

    async def run(self, burst=False):
        if self.queue._worker is not None:
            raise RuntimeError(f"{self.queue!r} is already running a worker")
        self.queue._worker = self
        signals = self._install_signals() if self.handle_signals else []
        try:
            await self.queue.storage.ensure_group()
            await self._heartbeat()
            lifespan = self.queue.lifespan
            async with lifespan(self.queue) if lifespan else contextlib.nullcontext():
                await self._loop(burst)
        finally:
            loop = asyncio.get_running_loop()
            for sig in signals:
                loop.remove_signal_handler(sig)
            self.queue._worker = None

    def stop(self, immediate=False):
        if immediate and not self._immediate.is_set():
            logger.info("worker %s cancelling its running jobs now", self.id)
            self._immediate.set()
        if not self.stopping:
            logger.info("worker %s stopping", self.id)
            self.stopping = True
            if self._reader is not None:
                self._reader.cancel()

    def _install_signals(self):
        loop = asyncio.get_running_loop()
        handlers = {
            signal.SIGTERM: lambda: self.stop(immediate=self.stopping),
            signal.SIGINT: partial(self.stop, immediate=True),
        }
        installed = []
        for sig, handler in handlers.items():
            try:
                loop.add_signal_handler(sig, handler)
            except (NotImplementedError, RuntimeError, ValueError):
                continue
            installed.append(sig)
        return installed

    async def _loop(self, burst):
        logger.info(
            "worker %s started on queue %s with %d tasks",
            self.id,
            self.queue.name,
            len(self.queue.tasks),
        )
        watchdogs = [
            asyncio.create_task(self._heartbeat_forever()),
            asyncio.create_task(self._watch_stalls_forever()),
        ]
        background = []
        if burst:
            await self.crons.tick()
        elif self.queue.crons:
            background.append(asyncio.create_task(self._crons_forever()))
        self._reader = asyncio.create_task(self._read(burst))
        try:
            await self._reader
        except asyncio.CancelledError:
            if not self.stopping or asyncio.current_task().cancelling():
                raise
        finally:
            for task in background:
                task.cancel()
            await asyncio.gather(*background, return_exceptions=True)
            try:
                await self._drain()
            finally:
                for task in watchdogs:
                    task.cancel()
                await asyncio.gather(*watchdogs, return_exceptions=True)
                await self._retire()

    async def _read(self, burst):
        storage = self.queue.storage
        last_lost_check = 0
        while not self.stopping:
            free = self.max_jobs - len(self.running)
            if free == 0:
                await self._wait_for_slot()
                continue
            try:
                if burst or time.monotonic() - last_lost_check >= LOST_CHECK_S:
                    last_lost_check = time.monotonic()
                    await self._drop_abandoned()
                entries = await storage.read(
                    self.id, free, None if burst else self.block_ms
                )
            except (*RETRY_ERRORS, ResponseError) as e:
                if burst:
                    raise
                await self._recover(e)
                continue
            for entry in entries:
                self._spawn(entry)
            if not entries and burst:
                if not self.running:
                    return
                await self._wait_for_slot()

    async def _recover(self, error):
        logger.exception("worker %s failed to read jobs, retrying", self.id)
        await asyncio.sleep(READ_RETRY_S)
        if "NOGROUP" in str(error):
            try:
                await self.queue.storage.ensure_group()
            except Exception:
                logger.exception("worker %s failed to recreate its group", self.id)

    def _spawn(self, entry):
        self.held.add(entry.id)
        task = asyncio.create_task(self._execute(entry))
        self.running.add(task)
        task.add_done_callback(self.running.discard)

    async def _drop_abandoned(self):
        storage = self.queue.storage
        for job_id in await storage.drop_abandoned(self.id, self.held):
            logger.warning(
                "job %s was abandoned, dropping it",
                job_id,
                extra={"valq_queue": self.queue.name, "valq_job_id": job_id},
            )

    async def _heartbeat(self):
        await self.queue.storage.heartbeat(self.id, HEARTBEAT_TTL_MS)

    async def _heartbeat_forever(self):
        while True:
            await asyncio.sleep(HEARTBEAT_S)
            try:
                await self._heartbeat()
            except Exception:
                logger.exception("worker %s heartbeat failed", self.id)

    async def _watch_stalls_forever(self):
        while True:
            slept = time.monotonic()
            await asyncio.sleep(STALL_CHECK_S)
            stalled = time.monotonic() - slept
            if stalled >= STALL_WARNING_S:
                logger.warning(
                    "worker %s event loop was blocked for about %.0fs; after %.0fs "
                    "other workers drop its jobs",
                    self.id,
                    stalled,
                    HEARTBEAT_TTL_MS / 1000,
                )

    async def _retire(self):
        try:
            await self.queue.storage.retire(self.id)
        except Exception:
            logger.exception("worker %s failed to deregister", self.id)

    async def _drain(self):
        if asyncio.current_task().cancelling():
            self.stop(immediate=True)
        if self.stopping:
            await self._grace()
            self._terminate()
        if self.running:
            await asyncio.gather(*self.running, return_exceptions=True)
        logger.info("worker %s stopped", self.id)

    async def _grace(self):
        if not self.running:
            return
        finished = asyncio.gather(*self.running, return_exceptions=True)
        immediate = asyncio.create_task(self._immediate.wait())
        try:
            await asyncio.wait(
                {finished, immediate},
                timeout=self.graceful_timeout,
                return_when=asyncio.FIRST_COMPLETED,
            )
        finally:
            immediate.cancel()

    def _terminate(self):
        self.terminating = True
        if self.calls:
            logger.warning(
                "worker %s cancelling %d running jobs", self.id, len(self.calls)
            )
        for call in self.calls.values():
            call.cancel()

    async def _crons_forever(self):
        while True:
            try:
                await self.crons.tick()
            except Exception:
                logger.exception("scheduling crons failed")
            await asyncio.sleep(CRON_POLL_S)

    async def _wait_for_slot(self):
        await asyncio.wait(self.running, return_when=asyncio.FIRST_COMPLETED)

    async def _execute(self, entry):
        try:
            await self._process(entry)
        except Exception:
            logger.exception(
                "job %s could not be started, dropping it",
                entry.job_id,
                extra=self._job_extra(entry),
            )
        finally:
            await self._finish(entry)

    async def _finish(self, entry):
        try:
            await self.queue.storage.finish(entry)
        except Exception:
            logger.exception(
                "job %s could not be finished",
                entry.job_id,
                extra=self._job_extra(entry),
            )
        finally:
            self.held.discard(entry.id)

    async def _process(self, entry):
        job_id = entry.job_id
        extra = self._job_extra(entry)
        outcome = await self.queue.storage.start(entry)
        if outcome == "missing":
            logger.warning(
                "job %s is no longer queued, dropping it",
                job_id,
                extra=extra,
            )
        elif outcome == "disabled":
            logger.info(
                "job %s belongs to a disabled function, dropping it",
                job_id,
                extra=extra,
            )
        else:
            await self._call(entry)

    async def _call(self, entry):
        job_id, name = entry.job_id, entry.function
        extra = self._job_extra(entry)
        task = self.queue.tasks.get(name)
        if task is None:
            logger.error(
                "job %s dropped: unknown function %s",
                job_id,
                name,
                extra=extra,
            )
            return
        try:
            args, kwargs = decode_payload(entry.payload)
        except PayloadError:
            logger.exception("job %s %s dropped", job_id, name, extra=extra)
            return
        if self.terminating:
            logger.warning(
                "job %s %s dropped by shutdown",
                job_id,
                name,
                extra=extra,
            )
            return
        enqueued_at = datetime.fromtimestamp(entry.enqueued_ms / 1000, UTC)
        context = JobContext(job_id, name, args, kwargs, entry.cron, enqueued_at)
        job_scope = self.queue.job_scope
        with job_scope(context) if job_scope else contextlib.nullcontext():
            await self._run_task(task, context, extra)

    async def _run_task(self, task, context, extra):
        job_id, name = context.id, context.name
        start = time.monotonic()
        call = asyncio.create_task(self._middleware_chain(task, context)())
        self.calls[job_id] = call
        try:
            await call
        except asyncio.CancelledError:
            if not self.terminating or asyncio.current_task().cancelling():
                raise
            logger.warning(
                "job %s %s cancelled by shutdown, dropping it",
                job_id,
                name,
                extra=extra,
            )
            return
        except Exception:
            logger.exception("job %s %s failed", job_id, name, extra=extra)
            return
        finally:
            del self.calls[job_id]
        logger.info(
            "job %s %s complete in %.3fs",
            job_id,
            name,
            time.monotonic() - start,
            extra=extra,
        )

    def _job_extra(self, entry):
        return {
            "valq_queue": self.queue.name,
            "valq_job_id": entry.job_id,
            "valq_task": entry.function,
            "valq_cron": entry.cron,
        }

    def _middleware_chain(self, task, context):
        timeout_ms = task.job_timeout_ms

        async def call_task():
            timeout = asyncio.timeout(timeout_ms / 1000)
            try:
                async with timeout:
                    return await task.fn(*context.args, **context.kwargs)
            except TimeoutError as e:
                if not timeout.expired():
                    raise
                raise JobTimeout(
                    f"{task.name} timed out after {timeout_ms / 1000:g}s"
                ) from e

        call_next = call_task
        for middleware in reversed(self.queue.middleware):
            call_next = partial(middleware, context, call_next)
        return call_next
