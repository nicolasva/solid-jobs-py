"""Read/inspect API over the SolidJobs Redis keyspace (counters, channels, nodes, claims...)."""

import json
import time
from datetime import datetime

from . import keyspace, settings
from .errors import InvalidJobError
from .publisher import Publisher
from .utilities import load_object, pairs, scan


def _cfg(config):
    return config or settings.config()


def _time(seconds):
    return datetime.fromtimestamp(float(seconds)) if seconds is not None else None


class Counters:
    def __init__(self, config=None):
        self.config = _cfg(config)

    @property
    def _pool(self):
        return self.config.redis_pool

    def completed(self):
        return int(self._pool.call("GET", keyspace.PROCESSED) or 0)

    def failed(self):
        return int(self._pool.call("GET", keyspace.FAILED) or 0)

    def ready(self):
        return sum(channel.size() for channel in Channel.catalog(self.config))

    def planned(self):
        return int(self._pool.call("ZCARD", keyspace.PLANNED))

    def retrying(self):
        return int(self._pool.call("ZCARD", keyspace.RETRIES))

    def discarded(self):
        return int(self._pool.call("ZCARD", keyspace.DISCARDED))

    def held(self):
        """Due jobs that the scheduler holds because their channel routes away from this Redis (see HeldTasks)."""
        return HeldTasks(self.config, limit=None).size()

    def quarantined(self):
        return QuarantinedTasks(self.config).size()

    def nodes(self):
        return int(self._pool.call("SCARD", keyspace.NODES))

    def executions(self):
        return sum(node.active_count() for node in Nodes(self.config))

    def reset(self):
        self._pool.call("DEL", keyspace.PROCESSED, keyspace.FAILED)
        return self


class StoredTask:
    """``raw`` has the exact bytes of the job: a str, or bytes when they are not valid UTF-8."""

    def __init__(self, raw, score=None, config=None, owner=None):
        self.raw = raw
        self.envelope = json.loads(raw.decode("utf-8", "replace") if isinstance(raw, bytes) else raw)
        self.score = float(score) if score is not None else None
        self.config = _cfg(config)
        self.owner = owner

    id = property(lambda self: self.envelope.get("id"))
    channel = property(lambda self: self.envelope.get("channel"))
    task = property(lambda self: self.envelope.get("task"))
    arguments = property(lambda self: self.envelope.get("arguments"))
    created_at = property(lambda self: self._millis("created_ms"))
    queued_at = property(lambda self: self._millis("queued_ms"))
    due_at = property(lambda self: _time(self.score))

    def remove(self):
        if isinstance(self.owner, TimedTasks):
            return self.config.redis_pool.idempotent_call("ZREM", self.owner.key, self.raw)
        if isinstance(self.owner, Channel):
            # Not safe to repeat: a list can hold the same bytes twice.
            return self.config.redis_pool.call("LREM", self.owner.storage_key, 1, self.raw)
        return False

    def requeue(self):
        """Publishes the job, then removes it from where it is stored. A failure in between leaves the job twice, never
        zero times. It stays if a publish interceptor suppresses its publication."""
        self._check_readable()
        job_id = Publisher(config=self.config).publish(self.envelope)
        if job_id:
            self.remove()
        return job_id

    def _check_readable(self):
        if isinstance(self.raw, bytes):
            raise InvalidJobError("The job is not valid UTF-8: it cannot be published again without a change")

    def _millis(self, field):
        value = self.envelope.get(field)
        return _time(float(value) / 1000) if value else None


class Channel:
    def __init__(self, name, config=None):
        self.name = str(name)
        self.config = _cfg(config)

    @classmethod
    def catalog(cls, config=None):
        config = _cfg(config)
        return [cls(name, config) for name in sorted(config.redis_pool.call("SMEMBERS", keyspace.CHANNELS) or [])]

    @property
    def storage_key(self):
        return keyspace.channel(self.name)

    def __iter__(self):
        raws = self.config.redis_pool.execute(["LRANGE", self.storage_key, 0, -1], exact=True)
        for raw in reversed(raws or []):
            yield StoredTask(raw, config=self.config, owner=self)

    def size(self):
        return int(self.config.redis_pool.call("LLEN", self.storage_key))

    def waiting_time(self):
        raw = self.config.redis_pool.call("LINDEX", self.storage_key, -1)
        if not raw:
            return 0.0
        envelope = json.loads(raw)
        stamp = envelope.get("queued_ms") or envelope.get("created_ms")
        return max(time.time() - float(stamp) / 1000, 0.0) if stamp else 0.0

    def purge(self):
        with self.config.redis_pool.pipelined() as pipeline:
            pipeline.call("DEL", self.storage_key)
            pipeline.call("SREM", keyspace.CHANNELS, self.name)
        return self

    def paused(self):
        return int(self.config.redis_pool.call("SISMEMBER", keyspace.PAUSED_CHANNELS, self.name)) == 1

    def pause(self):
        self.config.redis_pool.call("SADD", keyspace.PAUSED_CHANNELS, self.name)
        return self

    def resume(self):
        self.config.redis_pool.call("SREM", keyspace.PAUSED_CHANNELS, self.name)
        return self


class TimedTasks:
    def __init__(self, key, config=None):
        self.key = key
        self.config = _cfg(config)

    def __iter__(self):
        values = self.config.redis_pool.execute(["ZRANGE", self.key, 0, -1, "WITHSCORES"], exact=True)
        for raw, score in pairs(values):
            yield StoredTask(raw, score=score, config=self.config, owner=self)

    def size(self):
        return int(self.config.redis_pool.call("ZCARD", self.key))

    def purge(self):
        self.config.redis_pool.call("DEL", self.key)
        return self

    def locate(self, *ids):
        wanted = {i for group in ids for i in (group if isinstance(group, (list, tuple, set)) else [group])}
        return [task for task in self if task.id in wanted]

    def requeue_all(self):
        for task in list(self):
            task.requeue()


class PlannedTasks(TimedTasks):
    def __init__(self, config=None):
        super().__init__(keyspace.PLANNED, config)


class RetryingTasks(TimedTasks):
    def __init__(self, config=None):
        super().__init__(keyspace.RETRIES, config)


class DiscardedTasks(TimedTasks):
    def __init__(self, config=None):
        super().__init__(keyspace.DISCARDED, config)


class HeldTask(StoredTask):
    """A due job held in PLANNED or RETRIES because its channel routes to a backend outside this Redis."""

    def __init__(self, raw, channel, backend, **options):
        super().__init__(raw, **options)
        self._channel = channel
        self.backend = backend

    channel = property(lambda self: self._channel)
    source = property(lambda self: self.owner.key)

    def requeue(self):
        """Publishes the job through the current routing, without publish interceptors, then removes it from its set. If
        the removal fails after the publication, the job exists twice, never zero times."""
        self._check_readable()
        job_id = Publisher(config=self.config).republish(self.envelope)
        self.remove()
        return job_id


class HeldTasks:
    """The due jobs that the scheduler holds instead of migrating them to another backend. Computed on read from the
    current routing."""

    PAGE_SIZE = 1_000

    def __init__(self, config=None, limit=10_000):
        self.config = _cfg(config)
        self.limit = limit

    def __iter__(self):
        if not self.config.routed():
            return
        publisher, cutoff, found = Publisher(config=self.config), time.time(), 0
        for key in (keyspace.RETRIES, keyspace.PLANNED):
            owner = TimedTasks(key, self.config)
            for raw, score in self._due(key, cutoff):
                envelope, reason = publisher.promotion_candidate(raw)
                if reason or self.config.local_redis_channel(envelope["channel"]):
                    continue
                channel = envelope["channel"]
                yield HeldTask(raw, channel, self.config.backend_name_for(channel), score=score, config=self.config,
                               owner=owner)
                found += 1
                if self.limit and found >= self.limit:
                    return

    def size(self):
        return sum(1 for _ in self)

    def _due(self, key, cutoff):
        offset = 0
        while page := self.config.redis_pool.execute(
                ["ZRANGE", key, "-inf", cutoff, "BYSCORE", "LIMIT", offset, self.PAGE_SIZE, "WITHSCORES"], exact=True):
            yield from pairs(page)
            offset += self.PAGE_SIZE


class QuarantinedTask:
    """What could not be read as a job, moved byte for byte out of the way: a member of PLANNED or RETRIES, or an entry of a
    channel or of a claimed list (``source``)."""

    def __init__(self, id, raw, metadata, config=None):
        self.id = id
        self.raw = raw
        self.metadata = metadata
        self.config = _cfg(config)

    source = property(lambda self: self.metadata.get("source"))
    reason = property(lambda self: self.metadata.get("reason"))
    job_id = property(lambda self: self.metadata.get("job_id"))
    channel = property(lambda self: self.metadata.get("channel"))
    task = property(lambda self: self.metadata.get("task"))

    @property
    def quarantined_at(self):
        stamp = self.metadata.get("quarantined_ms")
        return _time(float(stamp) / 1000) if stamp else None

    def delete(self):
        return QuarantinedTasks(self.config).delete(self.id)

    def requeue(self, envelope):
        """Publishes a corrected envelope like any new job (publish interceptors included). The entry is deleted only after
        the publication returned a job ID, so a failed or suppressed publication keeps it."""
        published = Publisher(config=self.config).publish(envelope)
        if published:
            self.delete()
        return published


class QuarantinedTasks:
    def __init__(self, config=None):
        self.config = _cfg(config)

    def __iter__(self):
        pool, cursor, seen = self.config.redis_pool, "0", set()
        while True:
            cursor, fields = pool.execute(["HSCAN", keyspace.QUARANTINE_RAW, cursor, "COUNT", 100], exact=True)
            entries = [(id, raw) for id, raw in pairs(fields) if id not in seen]
            if entries:
                seen.update(id for id, _ in entries)
                details = pool.call("HMGET", keyspace.QUARANTINE_META, *[id for id, _ in entries])
                for (id, raw), metadata in zip(entries, details):
                    yield QuarantinedTask(id, raw, load_object(metadata), self.config)
            if cursor == "0":
                return

    def size(self):
        return int(self.config.redis_pool.call("HLEN", keyspace.QUARANTINE_RAW))

    def find(self, id):
        pool = self.config.redis_pool
        raw = pool.execute(["HGET", keyspace.QUARANTINE_RAW, id], exact=True)
        if raw is None:
            return None
        return QuarantinedTask(id, raw, load_object(pool.call("HGET", keyspace.QUARANTINE_META, id)), self.config)

    def delete(self, id):
        with self.config.redis_pool.pipelined() as pipeline:
            pipeline.idempotent_call("HDEL", keyspace.QUARANTINE_RAW, id)
            pipeline.idempotent_call("HDEL", keyspace.QUARANTINE_META, id)
        return int(pipeline.results[0]) == 1


class Execution:
    def __init__(self, node_id, executor_id, raw):
        self.node_id = node_id
        self.executor_id = executor_id
        self.attributes = json.loads(raw)

    channel = property(lambda self: self.attributes.get("channel"))
    envelope = property(lambda self: self.attributes.get("envelope"))
    claim_token = property(lambda self: self.attributes.get("claim_token"))
    started_at = property(lambda self: _time(self.attributes["started_at"]))
    attempt = property(lambda self: int(self.attributes.get("attempt") or 1))


class Node:
    CONTROL_SIGNALS = {"pause": "TSTP", "shutdown": "TERM", "backtraces": "TTIN"}

    def __init__(self, identity, config=None):
        self.identity = identity
        self.config = _cfg(config)
        self.attributes = dict(pairs(self.config.redis_pool.call("HGETALL", keyspace.node(identity))))
        self.info = json.loads(self.attributes.get("info", "{}"))

    hostname = property(lambda self: self.info.get("hostname"))
    pid = property(lambda self: int(self.info.get("pid") or 0))
    channels = property(lambda self: self.info.get("channels") or [])

    def active_count(self):
        return int(self.attributes.get("busy") or 0)

    def concurrency(self):
        return int(self.attributes.get("concurrency") or 0)

    def quiet(self):
        return self.attributes.get("quiet") == "true"

    def last_seen_at(self):
        return _time(self.attributes["beat"]) if "beat" in self.attributes else None

    def request_control(self, action):
        signal = self.CONTROL_SIGNALS[action]
        self.config.redis_pool.call("LPUSH", keyspace.node_signals(self.identity), signal)
        return True

    def executions(self):
        fields = self.config.redis_pool.call("HGETALL", keyspace.node_work(self.identity))
        return [Execution(self.identity, executor, raw) for executor, raw in pairs(fields)]


class Nodes:
    def __init__(self, config=None):
        self.config = _cfg(config)

    def __iter__(self):
        for identity in self.config.redis_pool.call("SMEMBERS", keyspace.NODES) or []:
            node = Node(identity, self.config)
            if node.last_seen_at() is not None:
                yield node
            else:
                self.config.redis_pool.call("SREM", keyspace.NODES, identity)


class ClaimInfo:
    def __init__(self, raw):
        self.attributes = json.loads(raw)

    task_id = property(lambda self: self.attributes.get("task_id"))
    claim_token = property(lambda self: self.attributes.get("claim_token"))
    node_id = property(lambda self: self.attributes.get("node_id"))
    executor_id = property(lambda self: self.attributes.get("executor_id"))
    channel = property(lambda self: self.attributes.get("channel"))
    attempt = property(lambda self: int(self.attributes["attempt"]))
    claimed_at = property(lambda self: _time(self.attributes["claimed_at"]))


class Claims:
    def __init__(self, config=None):
        self.config = _cfg(config)

    def __iter__(self):
        pool = self.config.redis_pool
        for key in scan(pool, f"{keyspace.PREFIX}:node:*:claims"):
            for raw in pool.call("HVALS", key) or []:
                yield ClaimInfo(raw)

    def find_task(self, task_id):
        return next((claim for claim in self if claim.task_id == task_id), None)


class Executions:
    def __init__(self, config=None):
        self.nodes = Nodes(config)

    def __iter__(self):
        for node in self.nodes:
            yield from node.executions()
