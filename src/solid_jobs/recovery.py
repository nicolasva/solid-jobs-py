import os
import re
import socket
import time

from . import heartbeat, keyspace, publication_barrier, quarantine
from .errors import RedisCommandError, RedisError
from .instrumentation import emit, worker_attributes
from .utilities import load_object, realtime_milliseconds, scan

CLAIMED_PATTERN = f"{keyspace.PREFIX}:node:*:claimed:*"

# How long a crash counts after the last one.
MEMORY_MS = 72 * 60 * 60 * 1000

# What the discarded tasks and the events say of a job that is abandoned: the same in all languages.
ABANDONED = "SolidJobs::TooManyCrashes"

# Gives one job back to its channel, or abandons it.
#
# KEYS: claimed list, channel, publication barrier, claims of the node, attempts.
# ARGV: payload, barrier owner, barrier TTL (ms), executor, claim token, key of the crashes of the job, time that a crash counts
# (ms), how many jobs can have caused the end of this claim (empty: the script finds out), then for a job that is abandoned: key
# of the discarded tasks, time, oldest time and last rank that they keep, time in milliseconds, id of the job.
# The two keys among them are new here. Redis refuses a whole call for one of its KEYS, and the permissions of an older version
# do not name them.
#
# The jobs that can have ended a server are those that it was running. Not those that it had reserved ahead (``behind`` names the
# claim that they wait for), nor those that a stop had to interrupt (``stopping``). The first call for a node writes their number
# into all its claims (``ended_with``), because each call takes one away. If one has no number, the node was judged by mistake
# and has taken this job since: they are counted again. A crash is a field of the job named after the claim, so it counts once,
# whatever is sent again or interrupted.
#
# The job is only abandoned if it was alone. So another job cannot be the cause, see RESERVE in claim.py.
#
# The payload is moved as it is: cjson would change its numbers and its empty lists. It leaves the claimed list last, because Lua
# has no rollback. Sent again after a lost reply, the call finds its own barrier.
#
# Replies 0 if there is nothing to do, {1, crashes, jobs} for a job given back and {2, crashes, 1} for an abandoned one. The number
# of jobs is 0 if this is no crash of the job, and -1 if Redis refuses the key of its crashes: it comes back all the same.
RESTORE_ONE = """\
local function read(metadata)
  local readable, claim = pcall(cjson.decode, metadata or "")
  if readable and type(claim) == "table" and type(claim["claim_token"]) == "string" then
    return claim
  end
  return {claim_token = ""}
end

local function given_back(limit)
  local jobs = limit and redis.pcall("hget", ARGV[6], ARGV[5])
  if type(jobs) == "table" then
    return {1, 0, -1}
  end
  return {1, jobs and redis.call("hlen", ARGV[6]) or 0, tonumber(jobs or 0)}
end

-- The job with the reason of its end. Its other fields stay as they are
-- written. To find the commas between them, the rest is hidden in a copy.
local function abandoned_job(crashes)
  local function hide(text)
    return string.rep("_", #text)
  end
  local fields = string.match(ARGV[1], "{(.*)}")
  local commas = string.gsub(fields, string.char(92) .. ".", "__")
  commas = string.gsub(commas, '"[^"]*"', hide)
  commas = string.gsub(commas, "%b[]", hide)
  commas = string.gsub(commas, "%b{}", hide)

  local replaced = {
    ["__FIELD__"] = true,
    exception_type = true,
    exception_message = true,
    last_failed_ms = true,
    crash_count = true
  }
  local job, names, from = {}, {}, 1
  for comma in string.gmatch(commas .. ",", "(),") do
    local field = string.sub(fields, from, comma - 1)
    local name = string.match(field, '"([^"]*)"') or ""
    names[name] = true
    if not replaced[name] then
      table.insert(job, field)
    end
    from = comma + 1
  end
  if not names["first_failed_ms"] then
    table.insert(job, '"first_failed_ms":' .. ARGV[13])
  end
  if not names["failure_count"] then
    table.insert(job, '"failure_count":0')
  end
  table.insert(job, '"exception_type":"__ABANDONED__"')
  table.insert(job, '"exception_message":"its server has ended ' .. crashes .. ' times while it was running"')
  table.insert(job, '"last_failed_ms":' .. ARGV[13])
  table.insert(job, '"crash_count":' .. crashes)
  return "{" .. table.concat(job, ",") .. "}"
end

local claim = read(redis.call("hget", KEYS[4], ARGV[4]))
if redis.call("lindex", KEYS[1], -1) ~= ARGV[1] or claim["claim_token"] ~= ARGV[5] then
  local owner = redis.call("get", KEYS[3]) or ""
  if owner == ARGV[2] then
    return given_back(true)
  elseif string.sub(owner, 1, #ARGV[2] + 1) == ARGV[2] .. ":" then
    return {2, tonumber(string.sub(owner, #ARGV[2] + 2)), 1}
  end
  return 0
end

local limit = claim["max_crashes"]
local jobs = tonumber(ARGV[8])
if limit and not jobs then
  local entries, counted = redis.call("hgetall", KEYS[4]), true
  for index = 2, #entries, 2 do
    counted = counted and (string.find(entries[index], '"ended_with":', 1, true)
      or read(entries[index])["claim_token"] == "")
  end
  if not counted then
    local claims, tokens, running = {}, {}, 0
    for index = 1, #entries, 2 do
      local other = read(entries[index + 1])
      if other["claim_token"] ~= "" then
        claims[entries[index]] = other
        tokens[other["claim_token"]] = true
      end
    end
    for _, other in pairs(claims) do
      if other["stopping"] or (other["behind"] and tokens[other["behind"]]) then
        other["ended_with"] = 0
      else
        other["ended_with"] = nil
        running = running + 1
      end
    end
    for executor, other in pairs(claims) do
      other["ended_with"] = other["ended_with"] or running
      redis.call("hset", KEYS[4], executor, cjson.encode(other))
    end
    claim = claims[ARGV[4]]
  end
  jobs = claim["ended_with"]
end

local crashes, job
if limit and jobs > 0 then
  local counted = redis.pcall("hlen", ARGV[6])
  if type(counted) == "number" then
    crashes = counted + 1 - redis.call("hexists", ARGV[6], ARGV[5])
    if jobs == 1 and crashes > limit + (claim["doubt"] or 0) then
      job = abandoned_job(crashes)
    else
      redis.pcall("hset", ARGV[6], ARGV[5], jobs)
      redis.pcall("pexpire", ARGV[6], ARGV[7])
    end
  end
end

if job then
  redis.call("zadd", ARGV[9], ARGV[10], job)
  redis.call("zremrangebyscore", ARGV[9], "-inf", ARGV[11])
  redis.call("zremrangebyrank", ARGV[9], 0, ARGV[12])
  redis.call("set", KEYS[3], ARGV[2] .. ":" .. crashes, "PX", ARGV[3])
  redis.call("hdel", KEYS[5], ARGV[14])
  redis.call("del", ARGV[6])
else
  redis.call("set", KEYS[3], ARGV[2], "PX", ARGV[3])
  redis.call("rpush", KEYS[2], ARGV[1])
end
redis.call("rpop", KEYS[1])
if redis.call("exists", KEYS[1]) == 0 then
  redis.call("hdel", KEYS[4], ARGV[4])
end
if claim["suspect"] then
  redis.call("del", KEYS[4] .. ":gate")
end
if job then
  return {2, crashes, 1}
end
return given_back(limit)
""".replace("__FIELD__", publication_barrier.FIELD).replace("__ABANDONED__", ABANDONED)


def call(config, dead_identities=(), spare=None, **options):
    """Takes back the jobs claimed by the nodes that are gone, and returns their number. Those that end their server each time are
    abandoned instead.

    ``dead_identities``: nodes that the caller knows to be gone. ``spare``: one that it knows to be alive, whatever its last
    beat says. ``host_only``: leaves the other hosts to the scheduler of a server, which first makes sure that beats arrive.
    ``silent_since``: a dict in which the scheduler keeps, between two calls, since when it finds nodes silent.
    ``report(key, level, message)``: receives the errors of the scheduler, which logs them now and then.
    """
    return _Recovery(config, **options).run(dead_identities, spare)


def patience():
    """Three missed beats, in seconds."""
    return 3 * heartbeat.INTERVAL


def silence(pool, identity):
    """The seconds since the last beat of a node, infinite without any.

    Redis measures them, because the clocks of two hosts can differ. Only a beat that was cut before its EXPIRE has no time
    limit.
    """
    key = keyspace.node(identity)
    left = int(pool.call("PTTL", key))
    if left >= 0:
        return heartbeat.TTL - left / 1000
    beat = pool.call("HGET", key, "beat")
    return time.time() - float(beat) if beat else float("inf")


class _Recovery:
    def __init__(self, config, host_only=False, silent_since=None, report=None):
        self.config = config
        self.pool = config.redis_pool
        self.host_only = host_only
        self.silent_since = silent_since
        self.report = report or (lambda _key, level, message: getattr(config.logger, level)(message))

    def run(self, dead_identities, spare):
        recovered = 0
        nodes = self._claimed_lists()
        for identity in set(self.silent_since or ()) - set(nodes):
            del self.silent_since[identity]
        for identity, lists in nodes.items():
            if identity == spare:
                continue
            try:
                if identity in dead_identities or self._gone(identity):
                    recovered += sum(self._restore(source, identity, executor) for source, executor in lists)
            except RedisCommandError as error:
                self._refused(keyspace.node(identity), error)
        return recovered

    def _claimed_lists(self):
        """The claimed lists of each node, with their executor."""
        nodes = {}
        for source in scan(self.pool, CLAIMED_PATTERN):
            node, _, executor = source.partition(":claimed:")
            nodes.setdefault(node[len(f"{keyspace.PREFIX}:node:"):], []).append((source, executor))
        return nodes

    def _gone(self, identity):
        """Its beat has expired. Or its process is no longer on this host, and it has missed three beats: two containers can
        have the same host name, and each one only sees its own processes."""
        silent = silence(self.pool, identity)
        lasting = self._lasting(identity, silent >= heartbeat.TTL / 2)
        if silent < heartbeat.TTL or self.host_only:
            return silent >= patience() and _process_gone(identity)
        return lasting

    def _lasting(self, identity, silent):
        """Whether the scheduler has found this node silent for three beats. All beats vanish at once when the clock of Redis
        jumps or when Redis starts again on an old copy, and the servers that live need a moment to beat again."""
        if self.silent_since is None:
            return True
        if not silent:
            self.silent_since.pop(identity, None)
            return False
        now = time.monotonic()
        return now - self.silent_since.setdefault(identity, now) >= patience()

    def _restore(self, source, identity, executor):
        """A list that Redis refuses to move does not stop the others."""
        restored = 0
        try:
            # Only as many jobs as the list has now: a node that is judged dead by mistake goes on taking some.
            for _ in range(int(self.pool.call("LLEN", source))):
                restored += self._restore_oldest(source, identity, executor)
        except RedisCommandError as error:
            self._refused(source, error)
        return restored

    def _restore_oldest(self, source, identity, executor):
        claims = keyspace.claims(identity)
        payload = self.pool.execute(["LINDEX", source, -1], exact=True)
        if payload is None:
            return False
        envelope, reason = quarantine.read(payload)
        if reason is None and not isinstance(envelope.get("channel"), str):
            reason = "missing_channel"
        if reason:
            quarantine.move(self.config, source, payload, reason, claims=claims, executor=executor)
            self.report(("recovery", "quarantined", source), "warning",
                        f"SolidJobs moved an entry of {source} to the quarantine ({reason}); inspect it with QuarantinedTasks")
            return False
        claim = load_object(self.pool.call("HGET", claims, executor))
        token = claim.get("claim_token")
        if not isinstance(token, str):
            token = ""
        barrier = publication_barrier.prepare(publication=publication_barrier.publication_of(envelope, payload))
        now = time.time()
        reply = self.pool.idempotent_call(
            "EVAL", RESTORE_ONE, 5, source, keyspace.channel(envelope["channel"]), barrier.key, claims, keyspace.ATTEMPTS,
            payload, barrier.owner, publication_barrier.TIMEOUT_MS, executor, token, keyspace.crashes(envelope["id"]), MEMORY_MS, "",
            keyspace.DISCARDED, now, now - self.config.discarded_retention, -(self.config.discarded_limit + 1),
            realtime_milliseconds(), envelope["id"])
        if reply == 0:
            return False

        outcome, crashes, jobs = map(int, reply)
        digits = re.match(r"\d+", executor, re.ASCII)
        attributes = {"node_id": identity, "reservation_id": token, "attempt": claim.get("attempt"),
                      **worker_attributes(int(digits[0]) if digits else executor)}
        if jobs < 0:
            self.report(("recovery", "uncounted"), "warning",
                        "SolidJobs cannot count the crashes of its jobs, because Redis refuses the keys "
                        f"{keyspace.CRASHES_PREFIX}*: a job that ends its server each time comes back without a limit")
        elif jobs > 0:
            emit(self.config, "crashed", envelope, **attributes, crashes=crashes, max_crashes=claim.get("max_crashes"),
                 jobs_in_progress=jobs, abandoned=outcome == 2)
        if outcome == 2:
            self._abandoned(envelope, crashes, attributes)
            return False
        emit(self.config, "recovered", envelope)
        self._release_publication(barrier)
        return True

    def _abandoned(self, envelope, crashes, attributes):
        """The code of the application does not run here: it may be what ends the servers."""
        reason = f"its server has ended {crashes} times while it was running"
        emit(self.config, "dead", envelope, **attributes, error_class=ABANDONED, error_message=reason)
        self.config.logger.error("SolidJobs has abandoned job %s (%s): %s; inspect it with DiscardedTasks", envelope["id"],
                                 envelope.get("task"), reason)

    def _release_publication(self, barrier):
        try:
            publication_barrier.release(self.pool, [barrier])
        except RedisError as error:
            self.config.logger.warning("SolidJobs recovery barrier release failed; waiting for expiry: %s: %s",
                                       type(error).__name__, error)

    def _refused(self, key, error):
        self.report(("recovery", "refused", key), "error",
                    f"SolidJobs could not give back the jobs of {key}, they stay there: {type(error).__name__}: {error}")


def _process_gone(identity):
    hostname, _, rest = identity.partition(":")
    pid = rest.partition(":")[0]
    if hostname != socket.gethostname() or not pid.isdecimal():
        return False
    try:
        os.kill(int(pid), 0)
    except ProcessLookupError:
        return True
    except PermissionError:
        return False
    return False
