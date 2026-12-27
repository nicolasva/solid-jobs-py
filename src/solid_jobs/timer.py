import math
import random
import secrets
import time
import uuid
from dataclasses import dataclass

from . import keyspace, publication_barrier
from .errors import RedisCommandError, RedisConnectionError, RedisError
from .instrumentation import emit
from .publisher import Publisher
from .recovery import call as recover
from .utilities import dump_json, load_object, readable_text, realtime_milliseconds, run_script, sha1

COLLECTIONS = (keyspace.RETRIES, keyspace.PLANNED)
BATCH_SIZE = 100
SKIP_LIMIT = 1_000
NOTICE_INTERVAL = 60.0

# KEYS: source set, channel list, CHANNELS set, publication barrier.
# ARGV: member, payload, owner token, barrier TTL (ms), channel, due cutoff.
# Key types are checked before the first write because Lua has no rollback. The score check keeps a late call from
# moving an identical member that was scheduled again. A call that finds the member gone but its own barrier owner in
# place is a replay of a call that succeeded.
PROMOTE = """\
local expected = {"zset", "list", "set", "string"}
for index, key in ipairs(KEYS) do
  local kind = redis.call("type", key)["ok"]
  if kind ~= "none" and kind ~= expected[index] then
    return redis.error_reply("WRONGTYPE SolidJobs promotion: " .. key .. " is a " .. kind)
  end
end
local score = redis.call("zscore", KEYS[1], ARGV[1])
if score and tonumber(score) <= tonumber(ARGV[6]) then
  redis.call("zrem", KEYS[1], ARGV[1])
  redis.call("set", KEYS[4], ARGV[3], "PX", ARGV[4])
  redis.call("sadd", KEYS[3], ARGV[5])
  redis.call("lpush", KEYS[2], ARGV[2])
  return 1
end
if redis.call("get", KEYS[4]) == ARGV[3] then
  return 1
end
return 0
"""

# KEYS: source set, quarantine raw hash, quarantine metadata hash.
# ARGV: member, quarantine ID, metadata JSON, due cutoff.
QUARANTINE = """\
local expected = {"zset", "hash", "hash"}
for index, key in ipairs(KEYS) do
  local kind = redis.call("type", key)["ok"]
  if kind ~= "none" and kind ~= expected[index] then
    return redis.error_reply("WRONGTYPE SolidJobs quarantine: " .. key .. " is a " .. kind)
  end
end
local score = redis.call("zscore", KEYS[1], ARGV[1])
if score and tonumber(score) <= tonumber(ARGV[4]) then
  redis.call("hset", KEYS[2], ARGV[2], ARGV[1])
  redis.call("hset", KEYS[3], ARGV[2], ARGV[3])
  redis.call("zrem", KEYS[1], ARGV[1])
  return 1
end
if redis.call("hexists", KEYS[2], ARGV[2]) == 1 then
  return 1
end
return 0
"""

PROMOTE_SHA, QUARANTINE_SHA = sha1(PROMOTE), sha1(QUARANTINE)


@dataclass
class _Promotion:
    """A PROMOTE call whose outcome is unknown."""

    source: str
    raw: str | bytes
    envelope: dict
    barrier: publication_barrier.Entry

    kind = "promotion"


@dataclass
class _Quarantine:
    """A QUARANTINE call whose outcome is unknown."""

    source: str
    id: str
    metadata: dict
    reason: str

    kind = "quarantine"


def _describe(error):
    return f"{type(error).__name__}: {error}"


class Timer:
    """Moves due jobs from PLANNED and RETRIES to READY, and gives back the claims of dead nodes.

    A due member leaves its set only through one atomic script: PROMOTE moves it to READY, QUARANTINE moves a member that
    cannot be read as a job to the quarantine. Reading is not destructive, so a lost reply or a killed scheduler never
    loses a job.
    """

    def __init__(self, config):
        self.config = config
        self.publisher = Publisher(config=config)
        # The calls whose outcome is unknown: their reply was lost, or they failed with an error reply, which can also
        # answer the replay of a call that already ran. The next tick settles them.
        self._unconfirmed = []
        self._resume = {}
        self._notices = {}
        self._connection_warned = False
        self._stopped = lambda: False

    def enqueue_due(self, now=None):
        now = time.time() if now is None else now
        self._prune_notices()
        count = self._settle_unconfirmed()
        for collection in COLLECTIONS:
            count += self._promote_due(collection, now)
        return count

    def run(self, stop):
        self._stopped = stop
        try:
            while not stop():
                self._connection_warned = False
                self._guarded("recovery", lambda: recover(self.config, spare=self.config.identity))
                self._guarded("promotion", self.enqueue_due)
                self._interruptible_sleep(self._randomized_interval(), stop)
        finally:
            self.config.close()

    def _guarded(self, phase, work):
        """Each phase fails alone: an error in Recovery does not delay promotion. A connection error is logged once per
        tick."""
        try:
            work()
        except RedisConnectionError as error:
            if not self._connection_warned:
                self._connection_warned = True
                self.config.logger.warning("Redis scheduler poll failed, retrying: %s", _describe(error))
        except Exception as error:
            if self._notice("phase", phase, type(error).__name__):
                self.config.logger.error("SolidJobs scheduler %s failed: %s", phase, _describe(error))

    def _promote_due(self, collection, now):
        """Reads due members in score order without removing them.

        Promoted, quarantined or vanished members leave the set; skipped members (held, or refused by Redis) stay, so the
        read offset moves past them. After SKIP_LIMIT skipped members the next tick resumes where this one stopped.
        """
        offset = self._resume.pop(collection, 0)
        skipped = promoted = 0
        while True:
            page = self.config.redis_pool.execute(
                ["ZRANGE", collection, "-inf", now, "BYSCORE", "LIMIT", offset, BATCH_SIZE, "WITHSCORES"], exact=True)
            if not page:
                return promoted
            for raw, score in zip(page[0::2], page[1::2]):
                if self._stopped():
                    return promoted
                result = self._transfer(collection, raw, score, now)
                if result == "promoted":
                    promoted += 1
                elif result == "skipped":
                    offset += 1
                    skipped += 1
                    if skipped >= SKIP_LIMIT:
                        self._resume[collection] = offset
                        return promoted

    def _transfer(self, collection, raw, score, now):
        envelope, reason = self.publisher.promotion_candidate(raw)
        if reason:
            return self._quarantine(collection, raw, reason, now)
        channel = envelope["channel"]
        if not self.config.local_redis_channel(channel):
            return self._hold(collection, envelope, score)

        envelope["queued_ms"] = realtime_milliseconds()
        envelope[publication_barrier.FIELD] = secrets.token_hex(16)
        barrier = publication_barrier.prepare(publication=envelope[publication_barrier.FIELD])
        pending = _Promotion(collection, raw, envelope, barrier)
        try:
            result = self._evaluate(
                PROMOTE, PROMOTE_SHA, [collection, keyspace.channel(channel), keyspace.CHANNELS, barrier.key],
                raw, dump_json(envelope), barrier.owner, publication_barrier.TIMEOUT_MS, channel, now)
        except RedisCommandError as error:
            self._unconfirmed.append(pending)
            if self._notice("command_error", collection, channel):
                self.config.logger.error(
                    "SolidJobs could not confirm the promotion of job %s from %s to channel %s: %s; the next tick checks "
                    "whether Redis applied it and promotes the job again if not",
                    envelope["id"], collection, channel, _describe(error))
            return "skipped"
        except RedisError as error:
            self._interrupted(pending, error, f"promotion of job {envelope['id']}")
            raise
        if int(result) != 1:
            return "gone"
        self._confirm(pending)
        return "promoted"

    def _confirm(self, promotion):
        self.publisher.emit_persisted([promotion.envelope], [(self.config, [promotion.barrier])])

    def _settle_unconfirmed(self):
        """Settles the calls whose outcome was unknown at the previous tick.

        For a PROMOTE call, the barrier owner token proves that it moved the job, and a member still in its set shows that
        it did not: this tick promotes the member again. Otherwise the outcome stays unknown: the job is in READY at most
        once, possibly without its events, and it is never published again from here. A QUARANTINE call ran if its entry
        exists.

        An error reply to a check (for example NOPERM) drops its record and leaves the outcome unknown: the refusal can
        last, and a kept record would then stop the promotion of every other job. No job depends on its record, which a
        killed scheduler loses too: a promoted job runs once its barrier expires, any other one is still in its set. A
        connection or protocol error ends the tick and keeps the records not settled yet.
        """
        settled = 0
        while self._unconfirmed:
            pending = self._unconfirmed[0]
            try:
                outcome = self._outcome_of(pending)
            except RedisCommandError as error:
                self._unconfirmed.pop(0)
                self._report_refused_check(pending, error)
                continue
            self._unconfirmed.pop(0)
            if outcome == "promoted":
                self._confirm(pending)
                settled += 1
            elif outcome == "quarantined":
                self._announce_quarantine(pending)
            elif outcome == "unknown":
                self.config.logger.warning(
                    "SolidJobs promotion outcome unknown for job %s from %s: if it was promoted, it is in READY once "
                    "without job.enqueued and job.journaled events; it is not published again",
                    pending.envelope["id"], pending.source)
        return settled

    def _outcome_of(self, pending):
        pool = self.config.redis_pool
        if pending.kind == "quarantine":
            # QUARANTINE checks key types before writing: a quarantine key of another type shows that the call did not
            # run, and is not read as a hash.
            applied = (pool.call("TYPE", keyspace.QUARANTINE_RAW) == "hash"
                       and int(pool.call("HEXISTS", keyspace.QUARANTINE_RAW, pending.id)) == 1)
            return "quarantined" if applied else "not_applied"
        if pool.call("GET", pending.barrier.key) == pending.barrier.owner:
            return "promoted"
        return "unknown" if pool.call("ZSCORE", pending.source, pending.raw) is None else "not_applied"

    def _report_refused_check(self, pending, error):
        """Limited per set, because a lasting refusal concerns every record."""
        if not self._notice("refused_check", pending.kind, pending.source):
            return
        if pending.kind == "quarantine":
            subject = f"quarantine outcome unknown for entry {pending.id}"
            result = "the entry exists without a job.quarantined event"
        else:
            subject = f"promotion outcome unknown for job {pending.envelope['id']}"
            result = ("the job is in READY once without job.enqueued and job.journaled events and can run once its "
                      "publication barrier expires")
        self.config.logger.warning(
            "SolidJobs %s from %s: Redis refused the check (%s). If the call ran, %s; if not, a member still in its set is "
            "tried again", subject, pending.source, _describe(error), result)

    def _interrupted(self, pending, error, subject):
        """Records a call interrupted by a connection or protocol error for the next tick. The error ends this tick."""
        self._unconfirmed.append(pending)
        self.config.logger.warning("SolidJobs %s was interrupted (%s); its outcome is checked at the next tick",
                                   subject, type(error).__name__)

    def _hold(self, collection, envelope, score):
        channel, job_id = envelope["channel"], envelope["id"]
        backend = self.config.backend_name_for(channel)
        if self._notice("held_job", collection, job_id):
            due_at = float(score)
            emit(self.config, "promotion_blocked", envelope, backend=backend, source=collection,
                 due_at=due_at if math.isfinite(due_at) else None)
        if self._notice("held", collection):
            self.config.logger.warning(
                "SolidJobs is holding due jobs in %s whose channel routes away from this Redis keyspace (for example job "
                "%s, channel %s, backend %s); list and release them with HeldTasks", collection, job_id, channel, backend)
        return "skipped"

    def _quarantine(self, collection, raw, reason, now):
        pending = _Quarantine(collection, str(uuid.uuid4()), _quarantine_metadata(collection, raw, reason), reason)
        try:
            result = self._evaluate(
                QUARANTINE, QUARANTINE_SHA, [collection, keyspace.QUARANTINE_RAW, keyspace.QUARANTINE_META],
                raw, pending.id, dump_json(pending.metadata), now)
        except RedisCommandError as error:
            self._unconfirmed.append(pending)
            if self._notice("quarantine_error", collection):
                self.config.logger.error(
                    "SolidJobs could not confirm the quarantine of a malformed member of %s: %s; the next tick checks "
                    "whether Redis applied it and retries if not", collection, _describe(error))
            return "skipped"
        except RedisError as error:
            self._interrupted(pending, error, f"quarantine of a malformed member of {collection}")
            raise
        if int(result) != 1:
            return "gone"
        self._announce_quarantine(pending)
        return "quarantined"

    def _announce_quarantine(self, pending):
        metadata = pending.metadata
        emit(self.config, "quarantined",
             {"id": metadata.get("job_id"), "channel": metadata.get("channel"), "task": metadata.get("task")},
             quarantine_id=pending.id, reason=pending.reason, source=pending.source)
        if self._notice("quarantined", pending.source):
            self.config.logger.warning(
                "SolidJobs moved a malformed member of %s to the quarantine (%s); inspect it with QuarantinedTasks",
                pending.source, pending.reason)

    def _evaluate(self, script, sha, keys, *arguments):
        """PROMOTE and QUARANTINE recognise their own token, so they are safe to repeat."""
        return run_script(self.config.redis_pool, script, sha, keys, *arguments, idempotent=True)

    def _notice(self, *parts):
        """True once per NOTICE_INTERVAL for the same parts."""
        key, now = tuple(map(str, parts)), time.monotonic()
        last = self._notices.get(key)
        if last is not None and now - last < NOTICE_INTERVAL:
            return False
        self._notices[key] = now
        return True

    def _prune_notices(self):
        limit = time.monotonic() - NOTICE_INTERVAL
        self._notices = {key: noticed_at for key, noticed_at in self._notices.items() if noticed_at > limit}

    def _randomized_interval(self):
        return float(self.config.poll_interval_average) * (0.5 + random.random())

    @staticmethod
    def _interruptible_sleep(duration, stop):
        deadline = time.monotonic() + duration
        while not stop() and time.monotonic() < deadline:
            time.sleep(0.05)


def _quarantine_metadata(collection, raw, reason):
    """Only a fixed reason code and identifiers that are text are kept: the exact bytes are stored apart, and parser
    messages can quote them."""
    metadata = {"source": collection, "reason": reason, "quarantined_ms": realtime_milliseconds()}
    job = load_object(raw.decode("utf-8", "replace") if isinstance(raw, bytes) else raw)
    for name, value in (("job_id", job.get("id")), ("channel", job.get("channel")), ("task", job.get("task"))):
        if _is_identifier(value):
            metadata[name] = value
    return metadata


def _is_identifier(value):
    if isinstance(value, str):
        return "\ufffd" not in value and readable_text(value) == value
    return isinstance(value, int) and not isinstance(value, bool)
