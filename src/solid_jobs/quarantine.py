"""Where the scheduler, the workers and Recovery put what is not a job, byte for byte. QuarantinedTasks lists it."""
import json
import uuid

from . import keyspace
from .instrumentation import emit
from .utilities import dump_json, load_object, readable_text, realtime_milliseconds

# Moves the oldest entry of a list. KEYS: list, quarantine raw hash, quarantine metadata hash, and for a claimed list the
# claims of its node. ARGV: entry, quarantine ID, metadata JSON, executor.
# The entry leaves its list last, because Lua has no rollback. Sent again after a lost reply, the call finds its own ID.
FROM_LIST = """\
local expected = {"list", "hash", "hash", "hash"}
for index, key in ipairs(KEYS) do
  local kind = redis.call("type", key)["ok"]
  if kind ~= "none" and kind ~= expected[index] then
    return redis.error_reply("WRONGTYPE SolidJobs quarantine: " .. key .. " is a " .. kind)
  end
end
if redis.call("lindex", KEYS[1], -1) == ARGV[1] then
  redis.call("hset", KEYS[2], ARGV[2], ARGV[1])
  redis.call("hset", KEYS[3], ARGV[2], ARGV[3])
  redis.call("rpop", KEYS[1])
  if KEYS[4] and redis.call("exists", KEYS[1]) == 0 then
    redis.call("hdel", KEYS[4], ARGV[4])
  end
  return 1
end
return redis.call("hexists", KEYS[2], ARGV[2])
"""

# Puts the oldest entry of a list behind the jobs of its channel. KEYS: list, channel, and for a claimed list the claims of
# its node. ARGV: entry, executor.
POSTPONE = """\
if redis.call("lindex", KEYS[1], -1) == ARGV[1] then
  redis.call("lpush", KEYS[2], ARGV[1])
  redis.call("rpop", KEYS[1])
  if KEYS[3] and redis.call("exists", KEYS[1]) == 0 then
    redis.call("hdel", KEYS[3], ARGV[2])
  end
end
"""


def read(raw):
    """``(envelope, None)`` of a job, or ``(None, reason)`` with a fixed reason code. Redis reads JSON that Python refuses,
    such as a line break within a text."""
    try:
        envelope = json.loads(_text(raw))
    except (ValueError, RecursionError):
        return None, "invalid_json"
    if not isinstance(envelope, dict):
        return None, "not_an_object"
    id = envelope.get("id")
    if not isinstance(id, (str, int, float)) or isinstance(id, bool):
        return None, "missing_id"
    return envelope, None


def refusal_of(raw):
    """Why Redis does not take ``raw`` for a job. Python may well read it: the parser of Redis refuses half of a surrogate
    pair, for example."""
    return read(raw)[1] or "invalid_json"


def move(config, source, raw, reason, claims=None, executor=""):
    """Returns False if another process has moved the entry meanwhile. ``claims`` and ``executor`` belong to a claimed
    list."""
    id, metadata = str(uuid.uuid4()), describe(source, raw, reason)
    keys = [source, keyspace.QUARANTINE_RAW, keyspace.QUARANTINE_META, *([claims] if claims else [])]
    moved = config.redis_pool.idempotent_call("EVAL", FROM_LIST, len(keys), *keys, raw, id, dump_json(metadata), executor)
    if int(moved) != 1:
        return False
    announce(config, id, metadata)
    return True


def postpone(config, source, channel, raw, claims=None, executor=""):
    """For an entry that Redis refuses to put in the quarantine: this can last, and the jobs of the channel do not wait for
    it."""
    keys = [source, channel, *([claims] if claims else [])]
    config.redis_pool.idempotent_call("EVAL", POSTPONE, len(keys), *keys, raw, executor)


def store(config, source, raw, reason):
    """For an entry that has already left its list."""
    id, metadata = str(uuid.uuid4()), describe(source, raw, reason)
    with config.redis_pool.pipelined() as pipeline:
        pipeline.idempotent_call("HSET", keyspace.QUARANTINE_RAW, id, raw)
        pipeline.idempotent_call("HSET", keyspace.QUARANTINE_META, id, dump_json(metadata))
    announce(config, id, metadata)


def announce(config, id, metadata):
    emit(config, "quarantined",
         {"id": metadata.get("job_id"), "channel": metadata.get("channel"), "task": metadata.get("task")},
         quarantine_id=id, reason=metadata["reason"], source=metadata["source"])


def describe(source, raw, reason):
    """Only a fixed reason code and identifiers that are text are kept: the exact bytes are stored apart, and parser
    messages can quote them."""
    metadata = {"source": source, "reason": reason, "quarantined_ms": realtime_milliseconds()}
    job = load_object(_text(raw))
    for name, value in (("job_id", job.get("id")), ("channel", job.get("channel")), ("task", job.get("task"))):
        if _is_identifier(value):
            metadata[name] = value
    return metadata


def _text(raw):
    return raw.decode("utf-8", "replace") if isinstance(raw, bytes) else raw


def _is_identifier(value):
    if isinstance(value, str):
        return "\ufffd" not in value and readable_text(value) == value
    return isinstance(value, int) and not isinstance(value, bool)
