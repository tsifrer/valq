from collections import namedtuple

import valkey.asyncio as valkey
from valkey import exceptions
from valkey.asyncio.retry import Retry
from valkey.backoff import ExponentialBackoff
from valkey.exceptions import ResponseError

GROUP = "valq"
READ_BLOCK_MS = 5000
SOCKET_TIMEOUT_S = READ_BLOCK_MS / 1000 + 5
RETRY_ERRORS = (exceptions.ConnectionError, exceptions.TimeoutError)


Entry = namedtuple(
    "Entry", ["id", "job_id", "function", "payload", "enqueued_ms", "cron"]
)

ENQUEUE_JOB = """
local job_key, stream, disabled, cron_last = KEYS[1], KEYS[2], KEYS[3], KEYS[4]
local job_id, fn, payload = ARGV[1], ARGV[2], ARGV[3]
local cron, scheduled = ARGV[4], tonumber(ARGV[5])
if redis.call("SISMEMBER", disabled, fn) == 1 then
    return "disabled"
end
if cron ~= "" then
    local last = tonumber(redis.call("HGET", cron_last, cron))
    if last and last >= scheduled then
        return "stale"
    end
end
if redis.call("EXISTS", job_key) == 1 then
    return "duplicate"
end
if cron ~= "" then
    redis.call("HSET", cron_last, cron, scheduled)
end
local now = redis.call("TIME")
local now_ms = string.format("%d%03d", now[1], math.floor(now[2] / 1000))
local entry = redis.call(
    "XADD", stream, "*", "job_id", job_id, "function", fn, "payload", payload,
    "enqueued", now_ms, "cron", cron
)
redis.call("SET", job_key, entry)
return "enqueued"
"""

START_JOB = """
local job_key, disabled = KEYS[1], KEYS[2]
local entry_id, fn = ARGV[1], ARGV[2]
if redis.call("GET", job_key) ~= entry_id then
    return "missing"
end
if redis.call("SISMEMBER", disabled, fn) == 1 then
    return "disabled"
end
return "started"
"""

FINISH_JOB = """
local job_key, stream = KEYS[1], KEYS[2]
local group, entry_id = ARGV[1], ARGV[2]
redis.call("XACK", stream, group, entry_id)
redis.call("XDEL", stream, entry_id)
if redis.call("GET", job_key) == entry_id then
    redis.call("DEL", job_key)
end
"""

DROP_ABANDONED = """
local stream = KEYS[1]
local group, consumer, worker_prefix, job_prefix = ARGV[1], ARGV[2], ARGV[3], ARGV[4]
local held = {}
for i = 5, #ARGV do
    held[ARGV[i]] = true
end
local dropped = {}
for _, info in ipairs(redis.call("XINFO", "CONSUMERS", stream, group)) do
    local fields = {}
    for i = 1, #info, 2 do
        fields[info[i]] = info[i + 1]
    end
    local name = fields["name"]
    local mine = name == consumer
    if mine or redis.call("EXISTS", worker_prefix .. name) == 0 then
        local pending = redis.call(
            "XPENDING", stream, group, "-", "+", math.max(fields["pending"], 1), name
        )
        for _, item in ipairs(pending) do
            local entry_id = item[1]
            if not (mine and held[entry_id]) then
                local found = redis.call("XRANGE", stream, entry_id, entry_id)
                redis.call("XACK", stream, group, entry_id)
                redis.call("XDEL", stream, entry_id)
                if #found > 0 then
                    local job_id = found[1][2][2]
                    local job_key = job_prefix .. job_id
                    if redis.call("GET", job_key) == entry_id then
                        redis.call("DEL", job_key)
                    end
                    table.insert(dropped, job_id)
                end
            end
        end
        if not mine then
            redis.call("XGROUP", "DELCONSUMER", stream, group, name)
        end
    end
end
return dropped
"""

QUEUE_STATS = """
local stream = KEYS[1]
local group = ARGV[1]
local ready, running = 0, 0
if redis.call("EXISTS", stream) == 1 then
    for _, info in ipairs(redis.call("XINFO", "GROUPS", stream)) do
        local fields = {}
        for i = 1, #info, 2 do
            fields[info[i]] = info[i + 1]
        end
        if fields["name"] == group then
            running = fields["pending"]
        end
    end
    ready = math.max(redis.call("XLEN", stream) - running, 0)
end
return {ready, running}
"""


class Keys:
    def __init__(self, queue_name):
        if not queue_name or "{" in queue_name or "}" in queue_name:
            raise ValueError(f"invalid queue name {queue_name!r}")
        self.prefix = f"valq:{{{queue_name}}}:"
        self.stream = f"{self.prefix}stream"
        self.job_prefix = f"{self.prefix}job:"
        self.worker_prefix = f"{self.prefix}worker:"
        self.disabled = f"{self.prefix}disabled"
        self.cron_last = f"{self.prefix}cron-last"

    def job(self, job_id):
        return f"{self.job_prefix}{job_id}"

    def worker(self, worker_id):
        return f"{self.worker_prefix}{worker_id}"


def parse_entry(entry_id, fields):
    fields = {key.decode(): value for key, value in fields.items()}
    return Entry(
        entry_id.decode(),
        fields["job_id"].decode(),
        fields["function"].decode(),
        fields["payload"],
        int(fields["enqueued"]),
        fields["cron"].decode() or None,
    )


class Storage:
    def __init__(self, keys, url):
        self.keys = keys
        self.client = valkey.from_url(
            url,
            socket_timeout=SOCKET_TIMEOUT_S,
            retry=Retry(ExponentialBackoff(cap=2, base=0.1), 5),
            retry_on_error=list(RETRY_ERRORS),
        )
        self.enqueue_job = self.client.register_script(ENQUEUE_JOB)
        self.start_job = self.client.register_script(START_JOB)
        self.finish_job = self.client.register_script(FINISH_JOB)
        self.drop_abandoned_entries = self.client.register_script(DROP_ABANDONED)
        self.queue_stats = self.client.register_script(QUEUE_STATS)

    async def enqueue(self, job_id, function, payload, cron="", scheduled_ms=0):
        outcome = await self.enqueue_job(
            keys=[
                self.keys.job(job_id),
                self.keys.stream,
                self.keys.disabled,
                self.keys.cron_last,
            ],
            args=[job_id, function, payload, cron, scheduled_ms],
        )
        return outcome.decode()

    async def ensure_group(self):
        try:
            await self.client.xgroup_create(
                self.keys.stream, GROUP, id="0", mkstream=True
            )
        except ResponseError as e:
            if "BUSYGROUP" not in str(e):
                raise

    async def read(self, consumer, count, block_ms):
        response = await self.client.xreadgroup(
            GROUP, consumer, {self.keys.stream: ">"}, count=count, block=block_ms
        )
        if not response:
            return []
        _, entries = response[0]
        return [parse_entry(entry_id, fields) for entry_id, fields in entries]

    async def start(self, entry):
        outcome = await self.start_job(
            keys=[self.keys.job(entry.job_id), self.keys.disabled],
            args=[entry.id, entry.function],
        )
        return outcome.decode()

    async def finish(self, entry):
        await self.finish_job(
            keys=[self.keys.job(entry.job_id), self.keys.stream],
            args=[GROUP, entry.id],
        )

    async def disable(self, name):
        return bool(await self.client.sadd(self.keys.disabled, name))

    async def enable(self, name):
        return bool(await self.client.srem(self.keys.disabled, name))

    async def disabled(self):
        names = await self.client.smembers(self.keys.disabled)
        return sorted(name.decode() for name in names)

    async def heartbeat(self, worker_id, ttl_ms):
        await self.client.set(self.keys.worker(worker_id), 1, px=ttl_ms)

    async def drop_abandoned(self, consumer, held):
        dropped = await self.drop_abandoned_entries(
            keys=[self.keys.stream],
            args=[
                GROUP,
                consumer,
                self.keys.worker_prefix,
                self.keys.job_prefix,
                *held,
            ],
        )
        return [job_id.decode() for job_id in dropped]

    async def retire(self, worker_id):
        await self.client.delete(self.keys.worker(worker_id))

    async def stats(self):
        return await self.queue_stats(keys=[self.keys.stream], args=[GROUP])

    async def close(self):
        await self.client.aclose()
