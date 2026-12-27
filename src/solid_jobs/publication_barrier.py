import secrets
from collections import namedtuple

from . import keyspace
from .utilities import sha1

TIMEOUT_MS = 30_000
FIELD = "_solid_jobs_publication"
Entry = namedtuple("Entry", "key publication owner")
RELEASE = """\
local released = 0
for index, key in ipairs(KEYS) do
  if redis.call("get", key) == ARGV[index] then
    released = released + redis.call("del", key)
  end
end
return released
"""


def prepare(publication=None, owner=None):
    publication = publication or secrets.token_hex(16)
    return Entry(keyspace.publication(publication), publication, owner or secrets.token_hex(16))


def mark(target, entry):
    target.call("SET", entry.key, entry.owner, "PX", TIMEOUT_MS)


def release(redis_pool, entries):
    entries = list(entries)
    if not entries:
        return 0
    return redis_pool.idempotent_call(
        "EVAL", RELEASE, len(entries),
        *[entry.key for entry in entries], *[entry.owner for entry in entries],
    )


def publication_of(envelope, payload):
    """What names the barrier of a job, as in the FIND of a claim. Without a publication field (another program), the bytes of
    the job do."""
    publication = envelope.get(FIELD)
    return publication if isinstance(publication, str) else sha1(payload)


def strip(envelope):
    envelope.pop(FIELD, None)
    return envelope
