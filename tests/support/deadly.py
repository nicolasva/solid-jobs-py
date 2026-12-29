"""The application of the servers that test_crash_limit.py starts. It counts what happens in the Redis of REDIS_URL."""
import os
import signal
import time

from solid_jobs import Task, settings

RUNNING = "test:deadly:running"


def _redis():
    return settings.config().redis_pool


def _count(event):
    _redis().call("INCR", f"test:deadly:{event}")


def _long_job():
    """Whether a Long job is in progress on this server. It has a second to start."""
    deadline = time.monotonic() + 1
    while time.monotonic() < deadline:
        if _redis().call("GET", RUNNING) == str(os.getpid()):
            return True
        time.sleep(0.01)
    return False


class Deadly(Task):
    """Ends its server."""

    def execute_task(self):
        _count("together" if _long_job() else "alone")
        os.kill(os.getpid(), signal.SIGKILL)
        time.sleep(60)


class Long(Task):
    def execute_task(self, seconds):
        _redis().call("SET", RUNNING, os.getpid())
        _count("started")
        time.sleep(seconds)
        _redis().call("DEL", RUNNING)
        _count("ended")
