"""Recovery only takes the jobs of a server that has missed three beats, and a scheduler only judges the others while its own
beat arrives. With these helpers, a test does not have to wait for it."""
import contextlib
import time

from solid_jobs import conductor, heartbeat, keyspace


def write_beat(redis, identity, silence=0, late=0):
    """A beat of ``identity`` from ``silence`` seconds ago, by the clock of Redis. The clock of its host is late by ``late``
    seconds."""
    key = keyspace.node(identity)
    redis.call("HSET", key, "beat", time.time() - silence - late)
    redis.call("PEXPIRE", key, round((heartbeat.TTL - silence) * 1000))


def write_lasting_beat(redis, identity):
    """For a scheduler that runs without its heartbeat."""
    write_beat(redis, identity, silence=-3600)


@contextlib.contextmanager
def beat_interval(seconds):
    """The heartbeat and the scheduler read this interval each time."""
    interval = heartbeat.INTERVAL
    heartbeat.INTERVAL = conductor.INTERVAL = seconds
    try:
        yield
    finally:
        heartbeat.INTERVAL = conductor.INTERVAL = interval
