import os
import sys
import threading
import time

from solid_jobs import Blueprint, Task, settings

DONE_KEY = "test:done"
FAILS_KEY = "test:fails"


class RecordTask(Task, channel="default", max_failures=3):
    def execute_task(self, value):
        settings.config().redis_pool.call("SADD", DONE_KEY, str(value))


class FlakyTask(Task, channel="default", max_failures=3):
    @classmethod
    def retry_delay(cls, failure_count, error, envelope):
        return 0.1

    def execute_task(self, value):
        pool = settings.config().redis_pool
        if pool.call("INCR", f"{FAILS_KEY}:{value}") < 2:
            raise RuntimeError("boom")
        pool.call("SADD", DONE_KEY, str(value))


class CountTask(Task, channel="default", max_failures=3):
    def execute_task(self, value):
        settings.config().redis_pool.call("INCR", "test:count")


class CountedTask(Task, channel="default", max_failures=3):
    """Counts its runs under a key, without the connection of the worker."""

    while_running = None

    def execute_task(self, key, outcome=None):
        direct_redis().call("INCR", f"test:runs:{key}")
        if CountedTask.while_running is not None:
            CountedTask.while_running(key)
        if outcome == "fail":
            raise RuntimeError(f"failure of {key}")
        if outcome == "exit":
            sys.exit(3)


class ChangesItsArguments(Task, channel="default", max_failures=3):
    def execute_task(self, items):
        items.append(object())
        raise RuntimeError("boom")


class MarkedTask(Task, channel="default", max_failures=1):
    """Writes a line to a file, so that it needs no Redis. ``what``: "fail", "exit" (the first time), "spin" or "block" in
    native code for ``seconds``, "wait", "thread" (leaves one behind), "publish"."""

    @classmethod
    def retry_delay(cls, failure_count, error, envelope):
        return 0.05

    def execute_task(self, path, line, what=None, seconds=0):
        with open(path) as file:
            first = line not in file.read().split()
        with open(path, "a") as file:
            file.write(f"{line}\n")
        end = time.monotonic() + seconds
        if what == "fail":
            raise RuntimeError("boom")
        if what == "exit" and first:
            sys.exit(3)
        if what == "spin":
            while time.monotonic() < end:
                pass
        if what == "wait":
            while time.monotonic() < end:
                time.sleep(0.01)
        if what == "block":
            time.sleep(seconds)
        if what == "thread":
            threading.Thread(target=time.sleep, args=(seconds,)).start()
        if what == "publish":
            RecordTask.with_options(channel="redis-channel").enqueue(line)


class WarmMarked(MarkedTask, channel="default", max_failures=0, execution_mode="warm"):
    pass


class EndOfWorker(BaseException):
    def __str__(self):
        raise RuntimeError("no message")


class EndsItsWorker(Task, channel="default", max_failures=0):
    """The failure of this job goes through an instrumenter that ends the worker, which no error of a job does."""

    def execute_task(self, unreadable=False):
        class Ends:
            def instrument(self, name, payload=None):
                if name == "job.failed":
                    raise EndOfWorker if unreadable else SystemExit("a defect")

        settings.config().instrumenter = Ends()
        raise RuntimeError("boom")


class PutsAnObjectIntoItsEnvelope(Task, channel="default", max_failures=3):
    @classmethod
    def retry_delay(cls, failure_count, error, envelope):
        envelope["context"] = object()
        return 0

    def execute_task(self, value):
        raise RuntimeError("boom")


class NestsItsArguments(Task, channel="default", max_failures=3):
    """Deeper than JSON can write."""

    @classmethod
    def retry_delay(cls, failure_count, error, envelope):
        return 0

    def execute_task(self, box):
        for _ in range(100_000):
            box["value"] = {"value": box["value"]}
        raise RuntimeError("boom")


class BusyTask(Task, channel="default", max_failures=3):
    """Counts itself at its end, over the connection of the worker."""

    def execute_task(self, outcome):
        for _ in range(100_000):
            pass
        if outcome == "fail":
            raise RuntimeError("boom")
        settings.config().redis_pool.call("INCR", "test:busy")


def direct_redis():
    global _direct
    if _direct is None:
        _direct = Blueprint(redis_url=os.environ["REDIS_URL"], concurrency=1)
    return _direct.redis_pool


_direct = None
