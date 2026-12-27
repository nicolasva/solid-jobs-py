import logging
import os
import queue
import sys
import threading
import time
import unittest

from solid_jobs import Blueprint, settings
from solid_jobs.engine import Engine

REDIS_URL = os.environ.get("REDIS_URL", "redis://127.0.0.1:6390/15")
SUPPORT = os.path.join(os.path.dirname(__file__), "..")
if SUPPORT not in sys.path:
    sys.path.insert(0, SUPPORT)


class RedisTestCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        settings.reset()
        cls.config = settings.use_config(Blueprint(redis_url=REDIS_URL, concurrency=2))
        cls.config.requires = ["tests.support.jobs"]
        cls.config.poll_interval_average = 0.2
        cls.config.shutdown_timeout = 3.0

    @classmethod
    def tearDownClass(cls):
        settings.reset()

    def setUp(self):
        self.redis = self.config.redis_pool
        self.redis.call("FLUSHDB")


def wait_for(predicate, timeout=15, interval=0.02):
    deadline = time.monotonic() + timeout
    while True:
        value = predicate()
        if value:
            return value
        if time.monotonic() > deadline:
            raise AssertionError("wait_for timed out")
        time.sleep(interval)


class Observer:
    """An instrumenter that keeps the events: ``(name, payload)``."""

    def __init__(self):
        self.events = []

    def instrument(self, name, payload=None):
        self.events.append((name, payload))

    def names(self):
        return [name.removeprefix("job.") for name, _ in self.events]


class Recorder(logging.Handler):
    """Keeps the messages of a logger: "WARNING ...", "ERROR ..."."""

    def __init__(self):
        super().__init__(logging.WARNING)
        self.lines = []

    def emit(self, record):
        self.lines.append(f"{record.levelname} {record.getMessage()}")


class IsolatedTestCase(unittest.TestCase):
    """A configuration of its own for each test, whose messages (``self.lines``) and events (``self.observer``) are kept."""

    def configure(self, **options):
        settings.reset()
        config = settings.use_config(Blueprint(**{"redis_url": REDIS_URL, "concurrency": 1, **options}))
        config.instrumenter = self.observer = Observer()
        config.poll_interval_average = 0.2
        recorder = Recorder()
        self.lines = recorder.lines
        self.addCleanup(setattr, config.logger, "propagate", config.logger.propagate)
        config.logger.propagate = False
        config.logger.addHandler(recorder)
        self.addCleanup(config.logger.removeHandler, recorder)
        self.addCleanup(settings.reset)
        self.config = config
        return config

    def redis_config(self, **options):
        """With an empty Redis: ``self.redis``."""
        config = self.configure(**options)
        self.redis = config.redis_pool
        self.redis.call("FLUSHDB")
        return config


def run_loop(runner, done, timeout=10):
    """Runs an Engine or a Worker in a thread until ``done()`` is true. Returns its result."""
    commands, outcome = queue.Queue(), {}

    def work():
        try:
            outcome["result"] = runner.run(commands)
        except BaseException as error:
            outcome["error"] = error

    thread = threading.Thread(target=work, daemon=True)
    thread.start()
    try:
        wait_for(lambda: "error" in outcome or done(), timeout, 0.005)
    finally:
        commands.put("stop")
        thread.join(15)
    if "error" in outcome:
        raise AssertionError(f"it ended: {outcome['error']!r}") from outcome["error"]
    return outcome["result"]


def run_engine(config, done, identity="host:1:engine", timeout=10):
    """Runs an Engine with its own connection until ``done()`` is true."""
    local = Blueprint.from_snapshot(config.snapshot())
    local.logger, local.instrumenter = config.logger, config.instrumenter
    return run_loop(Engine(local, identity=identity, processor_id=0), done, timeout)
