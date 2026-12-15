import logging

from croniter import croniter

from .utils import encode_payload, qualified_name

logger = logging.getLogger("valq.cron")

CRON_PREFIX = "cron:"


def cron_job_id(name):
    return f"{CRON_PREFIX}{name}"


class Cron:
    def __init__(
        self, fn, schedule, *, name=None, run_at_startup=False, job_timeout=None
    ):
        if not croniter.is_valid(schedule):
            raise ValueError(f"invalid cron schedule {schedule!r}")
        self.fn = fn
        self.schedule = schedule
        self.name = name or qualified_name(fn)
        self.run_at_startup = run_at_startup
        self.job_timeout = job_timeout

    def next_after(self, moment):
        return croniter(self.schedule, moment).get_next(type(moment))

    def __repr__(self):
        return f"<Cron {self.name} {self.schedule!r}>"


class CronScheduler:
    def __init__(self, queue, clock):
        self.queue = queue
        self.clock = clock
        self.due = None

    async def tick(self):
        now = self.clock()
        if self.due is None:
            self.due = {
                name: now if cron.run_at_startup else cron.next_after(now)
                for name, cron in self.queue.crons.items()
            }
        for cron in self.queue.crons.values():
            if self.due[cron.name] > now:
                continue
            scheduled, upcoming = self._latest_due(cron, now)
            try:
                await self._enqueue(cron, scheduled)
            except Exception:
                logger.exception("cron %s failed to enqueue, retrying", cron.name)
                continue
            self.due[cron.name] = upcoming

    def _latest_due(self, cron, now):
        latest, upcoming = self.due[cron.name], cron.next_after(self.due[cron.name])
        while upcoming <= now:
            latest, upcoming = upcoming, cron.next_after(upcoming)
        return latest, upcoming

    async def _enqueue(self, cron, scheduled):
        queue = self.queue
        outcome = await queue.storage.enqueue(
            cron_job_id(cron.name),
            cron.name,
            encode_payload((), {}),
            cron.name,
            int(scheduled.timestamp() * 1000),
        )
        if outcome == "duplicate":
            logger.info(
                "cron %s skipped its %s run: the previous run is still going",
                cron.name,
                scheduled,
            )
        elif outcome == "disabled":
            logger.debug(
                "cron %s is disabled, skipping its %s run", cron.name, scheduled
            )
        elif outcome == "stale":
            logger.debug(
                "cron %s skipped its %s run: another worker already enqueued it",
                cron.name,
                scheduled,
            )
        elif outcome == "enqueued":
            logger.info("cron %s enqueued its %s run", cron.name, scheduled)
