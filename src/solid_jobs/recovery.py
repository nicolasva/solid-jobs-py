import os
import socket
import time

from . import heartbeat, keyspace, publication_barrier, quarantine
from .errors import RedisCommandError, RedisError
from .instrumentation import emit
from .utilities import scan

CLAIMED_PATTERN = f"{keyspace.PREFIX}:node:*:claimed:*"

# KEYS: claimed list, channel, publication barrier, claims of the node.
# ARGV: payload, barrier owner, barrier TTL (ms), executor.
# The payload is moved as it is: cjson would change its numbers and its empty lists. It leaves the claimed list last,
# because Lua has no rollback. Sent again after a lost reply, the call finds its own barrier.
RESTORE_ONE = """\
if redis.call("lindex", KEYS[1], -1) == ARGV[1] then
  redis.call("set", KEYS[3], ARGV[2], "PX", ARGV[3])
  redis.call("rpush", KEYS[2], ARGV[1])
  redis.call("rpop", KEYS[1])
  if redis.call("exists", KEYS[1]) == 0 then
    redis.call("hdel", KEYS[4], ARGV[4])
  end
  return 1
end
if redis.call("get", KEYS[3]) == ARGV[2] then
  return 1
end
return 0
"""


def call(config, dead_identities=(), spare=None, **options):
    """Takes back the jobs claimed by the nodes that are gone, and returns their number.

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
                restored += self._restore_oldest(source, keyspace.claims(identity), executor)
        except RedisCommandError as error:
            self._refused(source, error)
        return restored

    def _restore_oldest(self, source, claims, executor):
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
        barrier = publication_barrier.prepare(publication=publication_barrier.publication_of(envelope, payload))
        moved = self.pool.idempotent_call(
            "EVAL", RESTORE_ONE, 4, source, keyspace.channel(envelope["channel"]), barrier.key, claims,
            payload, barrier.owner, publication_barrier.TIMEOUT_MS, executor)
        if int(moved) != 1:
            return False
        emit(self.config, "recovered", envelope)
        self._release_publication(barrier)
        return True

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
