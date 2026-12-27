import json
import random
import secrets
import time
from dataclasses import dataclass
from typing import Any

from . import keyspace, publication_barrier, quarantine
from .errors import RedisCommandError
from .instrumentation import emit, worker_attributes
from .utilities import load_object, run_script, sha1

TIMEOUT = 0.25

# How many jobs a claim looks at, and after how long a whole row of them that waits for its publication is taken for an
# abandoned batch.
LOOK_AHEAD = 20
ABANDONED_AFTER_MS = 5_000

# How often a claim logs that it has met something else than a job, or that Redis refuses the quarantine.
NOTICE_INTERVAL = 60.0


def _script(text):
    return (text.replace("__FIELD__", publication_barrier.FIELD).replace("__LOOK_AHEAD__", str(LOOK_AHEAD))
            .replace("__FRESH_MS__", str(publication_barrier.TIMEOUT_MS - ABANDONED_AFTER_MS)))


# Finds the oldest job of the channel whose publication is finished. A job that still has its barrier keeps its place: its
# publisher is at work, or it has gone and the barrier will expire. Only a row of LOOK_AHEAD such jobs could stop the
# channel until then: once abandoned, it goes behind the others. Recovery names the barrier of a job without a publication
# field after the bytes of the job.
#
# An entry that is not a job also keeps its place. Once it is the oldest one, it is returned without a job, and
# ``_set_aside`` moves it.
#
# The scripts take the job out of the channel last, because Lua has no rollback, and with LREM, which does not reply with
# the job once more: each copy of a large one costs time.
FIND = _script("""\
local function read(payload)
  local readable, job = pcall(cjson.decode, payload)
  if readable and type(job) == "table" then
    local kind = type(job["id"])
    if kind == "string" or kind == "number" then
      return job
    end
  end
end

local function find(prefix)
  local barrier
  local function published(payload, job)
    local publication = job["__FIELD__"]
    if type(publication) ~= "string" then
      publication = redis.sha1hex(payload)
    end
    barrier = prefix .. publication
    return redis.call("exists", barrier) == 0
  end

  local payload = redis.call("lindex", KEYS[1], -1)
  if not payload then
    return nil
  end
  local job = read(payload)
  if not job then
    return payload
  end
  if published(payload, job) then
    return payload, job
  end

  for index = 2, __LOOK_AHEAD__ do
    payload = redis.call("lindex", KEYS[1], -index)
    if not payload then
      return nil
    end
    job = read(payload)
    if job and published(payload, job) then
      return payload, job
    end
  end

  if redis.call("pttl", barrier) < __FRESH_MS__ then
    for _ = 1, __LOOK_AHEAD__ do
      redis.call("lpush", KEYS[1], redis.call("rpop", KEYS[1]))
    end
  end
  return nil
end
""")

# Replies nil without a job, {payload} for an entry that is not a job, and 0 if this worker already has a claim. It only
# asks for a job when it has none, so Redis has run an earlier call too late, after the worker had given up waiting for its
# reply. A second claim would hide the first one.
RESERVE = FIND + """\
if redis.call("exists", KEYS[2]) == 1 then
  return 0
end
local payload, job = find(ARGV[5])
if not job then
  return payload and {payload}
end

local attempt = redis.call("hincrby", KEYS[4], job["id"], 1)
local metadata = {
  task_id = job["id"],
  claim_token = ARGV[1],
  node_id = ARGV[2],
  executor_id = ARGV[3],
  channel = job["channel"],
  claimed_at = tonumber(ARGV[4]),
  attempt = attempt
}
redis.call("hset", KEYS[3], ARGV[3], cjson.encode(metadata))
redis.call("lpush", KEYS[2], payload)
redis.call("lrem", KEYS[1], -1, payload)
return {payload, attempt}
"""

POP_READY = FIND + """\
local payload, job = find(ARGV[1])
if not job then
  return payload and {payload}
end
redis.call("lrem", KEYS[1], -1, payload)
return payload
"""

REGISTER = """\
local attempt = redis.call("hincrby", KEYS[2], ARGV[1], 1)
local metadata = cjson.decode(ARGV[3])
metadata["attempt"] = attempt
redis.call("hset", KEYS[1], ARGV[2], cjson.encode(metadata))
return attempt
"""

ACK = """\
local metadata = redis.call("hget", KEYS[2], ARGV[2])
if not metadata then
  return 0
end
if cjson.decode(metadata)["claim_token"] ~= ARGV[3] then
  return 0
end
local removed = redis.call("lrem", KEYS[1], 1, ARGV[1])
redis.call("hdel", KEYS[2], ARGV[2])
if removed > 0 then
  redis.call("hdel", KEYS[3], ARGV[4])
end
return removed
"""

REQUEUE = """\
local metadata = redis.call("hget", KEYS[2], ARGV[2])
if not metadata then
  return 0
end
if cjson.decode(metadata)["claim_token"] ~= ARGV[3] then
  return 0
end
local removed = redis.call("lrem", KEYS[1], 1, ARGV[1])
if removed > 0 then
  redis.call("rpush", KEYS[3], ARGV[1])
end
redis.call("hdel", KEYS[2], ARGV[2])
return removed
"""

# ACK, then RESERVE with its own keys and arguments. In one script, both run or none does: as two commands, a Redis that
# has restarted could know only the second script, and the finished job would run again.
ACK_AND_RESERVE = """\
local acknowledged = 0
local held = redis.call("hget", KEYS[3], ARGV[3])
if held and cjson.decode(held)["claim_token"] == ARGV[7] then
  acknowledged = redis.call("lrem", KEYS[2], 1, ARGV[6])
  redis.call("hdel", KEYS[3], ARGV[3])
  if acknowledged > 0 then
    redis.call("hdel", KEYS[4], ARGV[8])
  end
end
local function reserve()
""" + RESERVE + """end
return {acknowledged, reserve()}
"""

RESERVE_SHA, POP_READY_SHA, REGISTER_SHA, ACK_SHA, REQUEUE_SHA, ACK_AND_RESERVE_SHA = (
    sha1(script) for script in (RESERVE, POP_READY, REGISTER, ACK, REQUEUE, ACK_AND_RESERVE))


@dataclass
class ClaimRecord:
    channel: str
    payload: str | bytes  # the exact bytes of the job: bytes when they are not valid UTF-8
    envelope: dict
    redis_pool: Any
    claimed_key: str | None
    claims_key: str | None
    executor_field: str
    claim_token: str | None
    attempt: int | None

    @property
    def id(self):
        return self.envelope["id"]

    # ACK and REQUEUE only act for the claim token that they carry, so they are safe to repeat. The RPUSH of an
    # unreliable claim is not.
    def complete(self):
        if self.claimed_key:
            removed = run_script(
                self.redis_pool, ACK, ACK_SHA, [self.claimed_key, self.claims_key, keyspace.ATTEMPTS],
                self.payload, self.executor_field, self.claim_token, self.id, idempotent=True)
            return int(removed) == 1
        return True

    def requeue(self):
        destination = keyspace.channel(self.channel)
        if self.claimed_key:
            removed = run_script(
                self.redis_pool, REQUEUE, REQUEUE_SHA, [self.claimed_key, self.claims_key, destination],
                self.payload, self.executor_field, self.claim_token, idempotent=True)
            return int(removed) == 1
        self.redis_pool.call("RPUSH", destination, self.payload)
        return True


class Claim:
    def __init__(self, config, identity=None, processor_id=None):
        self.config = config
        self.redis_pool = config.redis_pool
        self.channel_order = config.channel_order
        reliable = config.reliable_fetch
        self.channels = [keyspace.channel(name) for name, weight in config.redis_channel_entries
                         for _ in range(weight)]
        self.channel_names = {key: key[len(keyspace.CHANNEL_PREFIX):] for key in self.channels}
        self.available_channels = self.channels
        self.claimed_key = keyspace.claimed(identity, processor_id) if reliable and identity else None
        self.claims_key = keyspace.claims(identity) if self.claimed_key else None
        self.identity = identity
        self.processor_id = processor_id
        self.executor_field = str(processor_id)
        self.paused_refresh_at = 0.0
        self.channel_index = 0
        self.check_claimed = bool(self.claimed_key)
        self.pending = None
        self._current_token = None
        self._next_notices = {}

    def defer_ack(self, record, on_result):
        """Hold the acknowledgement so the next reservation sends it in the same Redis round trip.

        The ack still goes out before anything else the worker does, so fencing is unchanged; only the
        extra round trip disappears. ``on_result(bool)`` receives the fenced outcome once it is known.
        """
        if not record.claimed_key:
            on_result(True)
            return
        self.flush()
        self.pending = (record, on_result)

    def flush(self):
        """The acknowledgement stays pending until Redis has confirmed it. Its job does not run again meanwhile, and no
        other one is reserved."""
        if self.pending is None:
            return
        record, on_result = self.pending
        try:
            acknowledged = record.complete()
        except Exception:
            self.connection_failed()
            raise
        self.pending = None
        on_result(acknowledged)

    def next(self):
        if self.check_claimed:
            self.flush()
            self.check_claimed = False
            claim = self._existing_claim()
            if claim:
                return claim

        self._refresh_paused()
        channels = self.available_channels
        if not channels:
            self.flush()
            time.sleep(0.05)
            return None
        return (self._claim_reliable(channels) if self.claimed_key else self._claim_unreliable(channels)) or None

    def connection_failed(self):
        self.check_claimed = bool(self.claimed_key)

    def _record(self, payload, channel=None, claim_token=None, attempt=None):
        """The claim of a job that has left its channel, or the result of ``_set_aside`` if it is not a job: Redis can read
        some that Python refuses."""
        envelope, reason = quarantine.read(payload)
        channel = channel or (envelope or {}).get("channel")
        named = isinstance(channel, str)
        if reason or not named:
            return self._set_aside(payload, reason or "missing_channel", claimed=True,
                                   source=keyspace.channel(channel) if named else None)
        publication_barrier.strip(envelope)
        if claim_token is None:
            claim_token, attempt = self._register(envelope, channel)
        self._current_token = claim_token
        claim = ClaimRecord(
            channel=channel, payload=payload, envelope=envelope, redis_pool=self.redis_pool,
            claimed_key=self.claimed_key, claims_key=self.claims_key,
            executor_field=self.executor_field, claim_token=claim_token, attempt=attempt)
        emit(self.config, "reserved", envelope, reservation_id=claim_token, attempt=attempt,
             **worker_attributes(self.processor_id))
        return claim

    def _existing_claim(self):
        """The job that this worker has in Redis without knowing it: the reply was lost, or the call ran late. None if the
        caller already has it: a program that uses the backend directly can ask again too early."""
        payload = self.redis_pool.execute(["LINDEX", self.claimed_key, -1], exact=True)
        if payload is None:
            return None
        metadata = load_object(self.redis_pool.call("HGET", self.claims_key, self.executor_field))
        token = metadata.get("claim_token")
        if token and token == self._current_token:
            return None
        envelope, _ = quarantine.read(payload)
        if token and envelope and envelope["id"] == metadata.get("task_id"):
            return self._record(payload, claim_token=token, attempt=int(metadata["attempt"]))
        return self._record(payload)

    def _set_aside(self, payload, reason, claimed, source):
        """Moves what is not a job to the quarantine, from its channel (``source``) or from the claimed list. Without
        reliable fetch, a claimed one is in no list.

        Returns False: the channel may have other jobs. Or None if Redis refuses the quarantine: the entry stays in its
        channel, and the others have their turn.
        """
        entry = self.claimed_key if claimed else source
        owner = {"claims": self.claims_key, "executor": self.executor_field} if claimed else {}
        try:
            if entry:
                quarantine.move(self.config, entry, payload, reason, **owner)
            else:
                quarantine.store(self.config, source, payload, reason)
        except RedisCommandError as error:
            if not (entry and source):
                raise
            quarantine.postpone(self.config, entry, source, payload, **owner)
            self._notice("error", "SolidJobs could not move an entry of %s to the quarantine (%s), it stays there behind the "
                                  "jobs: %s: %s", source, reason, type(error).__name__, error)
            return None
        self._notice("warning", "SolidJobs moved an entry of %s to the quarantine (%s); inspect it with QuarantinedTasks",
                     source or entry, reason)
        return False

    def _notice(self, level, message, *arguments):
        now = time.monotonic()
        if now >= self._next_notices.get(level, 0.0):
            self._next_notices[level] = now + NOTICE_INTERVAL
            getattr(self.config.logger, level)(message, *arguments)

    def _register(self, envelope, channel):
        if not self.claimed_key:
            return None, None
        claim_token = secrets.token_hex(16)
        metadata = json.dumps({
            "task_id": envelope["id"], "claim_token": claim_token, "node_id": self.identity,
            "executor_id": self.processor_id, "channel": channel, "claimed_at": time.time(),
        })
        attempt = run_script(self.redis_pool, REGISTER, REGISTER_SHA,
                             [self.claims_key, keyspace.ATTEMPTS],
                             envelope["id"], self.processor_id, metadata)
        return claim_token, int(attempt)

    def _next_channel(self, channels):
        if self.channel_order == "shuffle":
            return random.choice(channels)
        channel = channels[self.channel_index % len(channels)]
        self.channel_index += 1
        return channel

    def _ordered_sources(self, channels):
        if self.channel_order == "priority":
            return list(dict.fromkeys(channels))
        if self.channel_order == "shuffle":
            shuffled = list(channels)
            random.shuffle(shuffled)
            return list(dict.fromkeys(shuffled))
        preferred = self._next_channel(channels)
        return list(dict.fromkeys([preferred, *channels]))

    def _claim_reliable(self, channels):
        for source in self._ordered_sources(channels):
            claim = self._claim_now(source)
            if claim is not None:
                return claim
        time.sleep(TIMEOUT)
        return None

    def _claim_unreliable(self, channels):
        for source in self._ordered_sources(channels):
            reply = run_script(self.redis_pool, POP_READY, POP_READY_SHA,
                               [source], keyspace.PUBLICATION_PREFIX, exact=True)
            if reply is None:
                continue
            if isinstance(reply, list):
                [payload] = reply
                claim = self._set_aside(payload, quarantine.refusal_of(payload), claimed=False, source=source)
            else:
                claim = self._record(reply, self.channel_names[source])
            if claim is not None:
                return claim
        time.sleep(TIMEOUT)
        return None

    def _claim_now(self, source):
        claim_token = secrets.token_hex(16)
        keys = [source, self.claimed_key, self.claims_key, keyspace.ATTEMPTS]
        arguments = (claim_token, self.identity, self.processor_id, time.time(), keyspace.PUBLICATION_PREFIX)
        if self.pending is not None:
            result = self._ack_and_reserve(keys, arguments)
        else:
            result = run_script(self.redis_pool, RESERVE, RESERVE_SHA, keys, *arguments, exact=True)
        if result == 0:
            return self._existing_claim()
        if result is None:
            return None
        payload, *attempt = result
        if not attempt:
            return self._set_aside(payload, quarantine.refusal_of(payload), claimed=False, source=source)
        return self._record(payload, self.channel_names[source], claim_token=claim_token,
                            attempt=int(attempt[0]))

    def _ack_and_reserve(self, keys, arguments):
        record, on_result = self.pending
        acknowledged, *reservation = run_script(  # without a job for it, Redis leaves the reservation out
            self.redis_pool, ACK_AND_RESERVE, ACK_AND_RESERVE_SHA, keys,
            *arguments, record.payload, record.claim_token, record.id, exact=True)
        self.pending = None
        on_result(int(acknowledged) == 1)
        return reservation[0] if reservation else None

    def _refresh_paused(self):
        now = time.monotonic()
        if now < self.paused_refresh_at:
            return
        paused = self.redis_pool.call("SMEMBERS", keyspace.PAUSED_CHANNELS) or []
        self.available_channels = (
            self.channels if not paused
            else [key for key in self.channels if self.channel_names[key] not in paused])
        self.paused_refresh_at = now + 5
