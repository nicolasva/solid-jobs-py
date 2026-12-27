"""The worker of a SolidEngine channel: nothing that the engine or the network answers ends it."""
import json
import math
import queue
import threading
import time
import unittest
import zlib

from solid_jobs import ExecutionHalt, Task, backends
from solid_jobs.backends import SolidEngine, SolidEngineConnectionError, SolidEngineError
from tests.helpers import IsolatedTestCase, run_loop, wait_for
from tests.support.fake_engine import FakeEngine, frame

SECOND_ID = "00000000-0000-4000-8000-000000000002"


class ProbeTask(Task, channel="default", max_failures=2):
    runs = []
    final = []
    outcome = delay = wait = final_error = None

    @classmethod
    def retry_delay(cls, failure_count, error, envelope):
        if isinstance(cls.delay, Exception):
            raise cls.delay
        return cls.delay

    @classmethod
    def after_final_failure(cls, envelope, error):
        cls.final.append((envelope["id"], str(error)))
        if cls.final_error is not None:
            raise cls.final_error

    def execute_task(self, value):
        self.runs.append(value)
        if ProbeTask.wait is not None:
            ProbeTask.wait()
        if ProbeTask.outcome is not None:
            raise ProbeTask.outcome


def envelope(**extra):
    return json.dumps({"id": "00000000-0000-4000-8000-000000000001", "task": f"{__name__}.ProbeTask", "arguments": ["v"],
                       "channel": "default", "max_failures": 2, **extra})


class EngineWorkerTest(IsolatedTestCase):
    def setUp(self):
        self.engine = FakeEngine()
        self.addCleanup(self.engine.close)
        config = self.configure()
        config.backend = "solid_engine"
        config.backends = {"solid_engine": {"url": self.engine.url, "lease_ms": 300, "timeout": 0.2}}
        config.retry_base_delay = 8
        ProbeTask.runs, ProbeTask.final = [], []
        ProbeTask.outcome = ProbeTask.delay = ProbeTask.wait = ProbeTask.final_error = None

    def worker(self, channels=(("default", 1),)):
        return backends.Worker(self.config, "solid_engine", channels)

    def run_worker(self, done, **options):
        return run_loop(self.worker(**options), done, timeout=5)

    def test_a_job_is_executed_and_acknowledged(self):
        self.engine.add(envelope())
        self.assertEqual(self.run_worker(lambda: self.engine.states() == ["completed"]), {"processed": 1, "failed": 0})
        self.assertEqual(ProbeTask.runs, ["v"])
        self.assertEqual(self.observer.names(), ["reserved", "started", "completed", "acknowledged"])
        payload = self.observer.events[0][1]
        self.assertEqual((payload["job_class"], payload["queue"], payload["attempt"], payload["reservation_id"],
                          payload["worker_id"]), (f"{__name__}.ProbeTask", "default", 1, "1", 0))

    def test_a_failed_reservation_is_tried_again(self):
        for code in ("overloaded", "shutting_down", "internal", "close"):
            with self.subTest(code):
                self.lines.clear()
                job = self.engine.add(envelope())
                rule = self.engine.answer("claim", code, times=3)
                self.run_worker(lambda: job.state == "completed")
                self.assertEqual((rule.hits, len(self.lines)), (3, 1), self.lines)
        self.assertEqual(ProbeTask.runs, ["v"] * 4)

    def test_an_acknowledgement_without_confirmation_leaves_the_job_to_its_lease(self):
        for code in ("overloaded", "shutting_down", "internal", "close"):
            with self.subTest(code):
                ProbeTask.runs.clear()
                self.observer.events.clear()
                job, before = self.engine.add(envelope()), self.engine.count("ack")
                self.engine.answer("ack", code)

                def done():
                    if self.engine.count("ack") == before + 1 and job.attempts == 1:
                        job.state = "ready"  # the lease expires
                    return job.state == "completed"

                self.assertEqual(self.run_worker(done), {"processed": 1, "failed": 0})
                self.assertEqual((ProbeTask.runs, self.observer.names().count("acknowledged")), (["v", "v"], 1))

    def test_the_acknowledgement_of_a_job_that_another_worker_has_is_refused_and_not_announced(self):
        job = self.engine.add(envelope())
        ProbeTask.wait = lambda: setattr(job, "reservation", job.reservation + 1)
        self.assertEqual(self.run_worker(lambda: self.engine.count("ack") == 1), {"processed": 0, "failed": 0})
        self.assertEqual(self.observer.names(), ["reserved", "started", "completed"])
        self.assertIn("Claim fencing rejected stale settlement", "\n".join(self.lines))

    def test_a_failed_job_is_tried_again_after_the_usual_delay_then_kept_as_dead(self):
        job = self.engine.add(envelope())
        ProbeTask.outcome = RuntimeError("boom")
        self.assertEqual(self.run_worker(lambda: job.state == "dead"), {"processed": 0, "failed": 3})
        self.assertEqual(len(ProbeTask.runs), 3)
        first, second = job.delays
        self.assertTrue(4_000 <= first <= 8_000 <= second <= 16_000, job.delays)
        self.assertEqual(ProbeTask.final, [(json.loads(job.payload)["id"], "boom")])
        self.assertEqual([name for name in self.observer.names() if name in ("retry_scheduled", "dead")],
                         ["retry_scheduled", "retry_scheduled", "dead"])

    def test_the_task_chooses_the_delay_or_ends_the_job(self):
        ProbeTask.outcome = RuntimeError("boom")
        for delay, stored in ((1.5, [1_500]), (-3, [0]), (1e300, [2 ** 53 - 1]), ("drop", []), ("archive", [])):
            with self.subTest(delay):
                ProbeTask.delay = delay
                job = self.engine.add(envelope(max_failures=1))
                self.run_worker(lambda: job.state == "dead")
                self.assertEqual(job.delays, stored)
        self.assertEqual(len(ProbeTask.final), 3, "drop and archive do not call after_final_failure")

    def test_retry_within_starts_when_the_job_is_created(self):
        ProbeTask.outcome = RuntimeError("boom")
        now = time.time() * 1000
        job = self.engine.add(envelope(retry_within=60, created_ms=now - 55_000, max_failures=0))
        self.run_worker(lambda: job.attempts >= 5)
        self.assertNotEqual(job.state, "dead")
        job.state = "completed"
        old = self.engine.add(envelope(retry_within=60, created_ms=now - 61_000), id=SECOND_ID)
        self.run_worker(lambda: old.state == "dead")
        self.assertEqual(old.attempts, 1)

    def test_a_callback_that_fails_does_not_end_the_worker(self):
        for change in ({"delay": math.nan}, {"delay": RuntimeError("callback")}, {"final_error": SystemExit(1)}):
            with self.subTest(change):
                ProbeTask.runs.clear()
                self.lines.clear()
                ProbeTask.delay, ProbeTask.final_error = change.get("delay"), change.get("final_error")
                ProbeTask.outcome = RuntimeError("boom")
                job = self.engine.add(envelope(max_failures=1))
                self.run_worker(lambda: job.state == "dead")
                self.assertEqual(len(ProbeTask.runs), 2)
                self.assertTrue(self.lines)

    def test_a_job_that_calls_exit_is_a_failed_job(self):
        ProbeTask.outcome = SystemExit(1)
        job = self.engine.add(envelope(max_failures=0))
        self.assertEqual(self.run_worker(lambda: job.state == "dead"), {"processed": 0, "failed": 1})

    def test_a_payload_that_is_not_a_job_is_kept_as_dead_and_the_next_job_runs(self):
        foreign = self.engine.add(b"\xff\x00", id="00000000-0000-4000-8000-0000000000aa")
        others = [self.engine.add(payload, id=f"00000000-0000-4000-8000-0000000000b{index}")
                  for index, payload in enumerate(("[1]", "[" * 100_000))]
        job = self.engine.add(envelope())
        self.run_worker(lambda: job.state == "completed")
        self.assertEqual([each.state for each in (foreign, *others)], ["dead"] * 3)
        self.assertIn("cannot run job 00000000-0000-4000-8000-0000000000aa", self.lines[0])

    def test_channels_are_visited_as_often_as_their_weight_says(self):
        self.run_worker(lambda: len(self.engine.claimed_channels) >= 40, channels=(("a", 3), ("b", 1)))
        first = zlib.crc32(b"a") % 65_535 + 1
        self.assertEqual(self.engine.claimed_channels[:40].count(first), 30)

    def test_the_lease_of_a_running_job_is_extended_also_after_a_cut_of_the_network(self):
        job = self.engine.add(envelope())
        self.engine.answer("extend", "close")
        ProbeTask.wait = lambda: wait_for(lambda: job.extended >= 2, 3)
        self.run_worker(lambda: job.state == "completed")
        self.assertEqual((ProbeTask.runs, self.engine.count("extend")), (["v"], 3))

    def test_a_lease_that_the_engine_refuses_to_extend_is_given_up_and_reported(self):
        job = self.engine.add(envelope())

        def wait():
            job.reservation += 1
            wait_for(lambda: self.lines, 3)
            time.sleep(0.25)

        ProbeTask.wait = wait
        self.run_worker(lambda: self.engine.count("ack") == 1)
        self.assertIn("lost the lease of job", self.lines[0])
        self.assertEqual(self.engine.count("extend"), 1)

    def test_a_job_reserved_during_a_stop_is_run_not_given_back(self):
        self.engine.add(envelope())
        self.engine.add(envelope(), id=SECOND_ID)
        commands = queue.Queue()
        ProbeTask.wait = lambda: commands.put("stop")
        self.assertEqual(self.worker().run(commands), {"processed": 1, "failed": 0})
        self.assertEqual((self.engine.states(), self.engine.count("nack")), (["completed", "ready"], 0))

    def test_a_job_that_is_interrupted_is_given_back_at_once_and_its_worker_ends(self):
        job = self.engine.add(envelope())
        worker, result = self.worker(), []
        ProbeTask.wait = self.endless
        thread = threading.Thread(target=lambda: result.append(worker.run(queue.Queue())))
        thread.start()
        wait_for(lambda: ProbeTask.runs)
        self.assertTrue(worker.interrupt_current())
        thread.join(5)
        self.assertEqual((result, job.state, job.delays), ([{"processed": 0, "failed": 0}], "ready", [0]))
        self.assertIn("stopped job", self.lines[-1])

    @staticmethod
    def endless():
        while True:
            time.sleep(0.005)

    def test_a_client_never_gives_a_request_the_reply_of_another_one(self):
        client = SolidEngine(self.engine.url, timeout=0.1)
        self.addCleanup(client.close)
        body = bytes(17)
        answer = lambda type, id: frame(type | 0x80, id, body)
        wrong = {
            "another request": lambda type, id, _: frame(type | 0x80, id + 1, body),
            "another type": lambda type, id, _: frame(0x84, id, body),
            "a bad checksum": lambda type, id, _: answer(type, id)[:-1] + bytes([answer(type, id)[-1] ^ 1]),
            "two replies": lambda type, id, _: answer(type, id) + frame(type | 0x80, id + 1, body),
            "no frame": lambda *_: b"HTTP/1.1 400 Bad Request\r\n\r\n",
            "nothing": lambda *_: b"",
        }
        job = {"task": "Probe", "arguments": []}
        for name, reply in wrong.items():
            with self.subTest(name):
                self.engine.answer("push", reply)
                if name == "two replies":
                    client.enqueue(job)
                    time.sleep(0.02)
                else:
                    with self.assertRaises(SolidEngineConnectionError) as raised:
                        client.enqueue(job)
                    self.assertTrue(raised.exception.outcome_unknown)
                before = len(self.engine.jobs)
                self.assertFalse(client.enqueue(job)["duplicate"])
                self.assertEqual(len(self.engine.jobs), before + 1)
        self.engine.answer("ping", "close")
        self.assertTrue(client.ping(), "a read is repeated")
        self.engine.answer("push", "overloaded")
        with self.assertRaises(SolidEngineError) as raised:
            client.enqueue(job)
        self.assertEqual((raised.exception.code, raised.exception.outcome_unknown), ("overloaded", False))

    def test_a_request_that_is_interrupted_leaves_no_reply_for_the_next_one(self):
        client = SolidEngine(self.engine.url, timeout=5)
        self.addCleanup(client.close)
        client.ping()
        link = client._link

        def interrupted():
            raise ExecutionHalt

        link._read = interrupted
        with self.assertRaises(ExecutionHalt):
            client.enqueue({"task": "Probe", "arguments": []})
        time.sleep(0.05)
        self.assertTrue(client.ping())
        self.assertIsNot(client._link, link)


if __name__ == "__main__":
    unittest.main()
