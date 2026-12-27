import os
import secrets
import socket
import time

from . import keyspace, publication_barrier
from .errors import RedisError
from .instrumentation import emit
from .utilities import scan

CLAIMED_PATTERN = f"{keyspace.PREFIX}:node:*:claimed:*"
# The payload is moved as it is: cjson would change its numbers and its empty lists. Without a publication field (another
# program), its barrier is named after its bytes, as in the TAKE of a claim.
RESTORE_ONE = """\
local payload = redis.call("rpop", KEYS[1])
if payload then
  local envelope = cjson.decode(payload)
  local publication = envelope["__FIELD__"] or redis.sha1hex(payload)
  redis.call(
    "set",
    ARGV[1] .. publication,
    ARGV[3],
    "PX",
    ARGV[2]
  )
  redis.call("rpush", "__PREFIX__:channel:" .. envelope["channel"], payload)
  return {payload, publication, ARGV[3]}
end
""".replace("__FIELD__", publication_barrier.FIELD).replace("__PREFIX__", keyspace.PREFIX)

HEARTBEAT_TTL = 60


def call(config, dead_identities=(), spare=None):
    """Requeues the claims of dead nodes into their channels.

    ``dead_identities`` forces specific nodes. ``spare`` names a node that the caller knows to be alive, whatever its last
    beat says.
    """
    recovered = 0
    pool = config.redis_pool
    for key in scan(pool, CLAIMED_PATTERN):
        node_key = key.split(":claimed:", 1)[0]
        identity = node_key[len(f"{keyspace.PREFIX}:node:"):]
        if identity == spare or (identity not in dead_identities and _alive(config, identity)):
            continue
        while True:
            restored = pool.call("EVAL", RESTORE_ONE, 1, key, keyspace.PUBLICATION_PREFIX,
                                 publication_barrier.TIMEOUT_MS, secrets.token_hex(16))
            if not restored:
                break
            payload, publication, owner = restored
            recovered += 1
            emit(config, "recovered", payload)
            _release_publication(config, publication, owner)
        pool.call("DEL", key)
        pool.call("DEL", keyspace.claims(identity))
    return recovered


def _release_publication(config, publication, owner):
    entry = publication_barrier.prepare(publication=publication, owner=owner)
    try:
        publication_barrier.release(config.redis_pool, [entry])
    except RedisError as error:
        config.logger.warning("SolidJobs recovery barrier release failed; waiting for expiry: %s: %s",
                              type(error).__name__, error)


def _alive(config, identity):
    hostname, _, rest = identity.partition(":")
    pid = rest.partition(":")[0]
    if hostname == socket.gethostname() and pid.isdigit() and not _process_alive(int(pid)):
        return False
    beat = config.redis_pool.call("HGET", keyspace.node(identity), "beat")
    return bool(beat) and time.time() - float(beat) < HEARTBEAT_TTL


def _process_alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True
