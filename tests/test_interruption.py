"""An interruption (ExecutionHalt) only reaches the code of the application. Anywhere else, it would cut a call to Redis
whose outcome nobody would know."""
import queue
import random
import sys
import threading
import time
import unittest

from solid_jobs import Blueprint, ExecutionHalt, gateway, keyspace, settings
from solid_jobs.catalog import Channel
from solid_jobs.engine import Engine
from solid_jobs.interruption import Interruptible
from tests.helpers import IsolatedTestCase
from tests.support.jobs import BusyTask


class InterruptibleTest(unittest.TestCase):
    def setUp(self):
        self.addCleanup(sys.setswitchinterval, sys.getswitchinterval())
        sys.setswitchinterval(0.00001)

    def test_an_interruption_never_comes_after_the_code_that_it_was_meant_for(self):
        guard, stop, sent = Interruptible(), threading.Event(), [0]

        def interrupt():
            while not stop.is_set():
                sent[0] += guard.interrupt()
                time.sleep(random.random() / 5_000)

        def work():
            for _ in range(random.randrange(60)):
                pass
            return "done"

        halted = done = 0
        thread = threading.Thread(target=interrupt)
        thread.start()
        try:
            end = time.monotonic() + 5
            while time.monotonic() < end:
                try:
                    done += guard.run(work) == "done"
                except ExecutionHalt:
                    halted += 1
                for _ in range(20):  # an ExecutionHalt here would end this test
                    pass
        finally:
            stop.set()
            thread.join()
        self.assertGreater(halted, 100)
        self.assertGreater(done, 100)
        self.assertEqual(sent[0], halted)

    def test_an_interruption_that_the_application_swallows_is_gone_too(self):
        guard, caught = Interruptible(), []

        def work():
            try:
                while True:
                    time.sleep(0.001)
            except Exception as error:
                caught.append(type(error))
            return "went on"

        threading.Timer(0.1, guard.interrupt).start()
        self.assertEqual(guard.run(work), "went on")
        self.assertEqual((caught, guard.interrupt()), ([ExecutionHalt], False))


class EngineInterruptionTest(IsolatedTestCase):
    def test_an_interruption_at_any_moment_leaves_each_job_exactly_where_it_belongs(self):
        """Done and acknowledged, planned again after its own error, or back in its channel."""
        self.redis_config()
        self.config.retry_base_delay = 1_000
        interrupted, jobs, begun = 0, 12, time.monotonic()
        # 10 seconds, or longer on a slow machine that has not met a running job often enough.
        while time.monotonic() < begun + (10 if interrupted > 10 else 60):
            self.redis.call("FLUSHDB")
            BusyTask.enqueue_many([[outcome] for outcome in ("ok", "fail") * (jobs // 2)])
            local = Blueprint.from_snapshot(self.config.snapshot())
            local.logger = self.config.logger
            engine, commands = Engine(local, identity="host:1:e", processor_id=0), queue.Queue()
            thread = threading.Thread(target=engine.run, args=(commands,))
            thread.start()
            time.sleep(random.random() / 30)
            interrupted += engine.interrupt_current()
            commands.put("stop")
            thread.join(10)
            self.assertFalse(thread.is_alive())
            done = int(self.redis.call("GET", "test:busy") or 0)
            waiting, retries = Channel("default", self.config).size(), self.redis.call("ZCARD", keyspace.RETRIES)
            self.assertEqual(self.redis.call("KEYS", f"{keyspace.PREFIX}:node:*"), [], self.lines)
            # One more when a job was cut after its last line: it is done, and runs again.
            self.assertIn(done + waiting + retries, (jobs, jobs + 1), (done, waiting, retries))
        self.assertGreater(interrupted, 10)
        self.assertEqual(self.lines, [])


def tearDownModule():
    settings.reset()
    gateway.shutdown()


if __name__ == "__main__":
    unittest.main()
