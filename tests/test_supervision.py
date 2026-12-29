"""A part of the server that ends by itself is noticed, and what is odd in one job does not end the worker of the others."""
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock

from solid_jobs import Conductor, gateway, keyspace, publication_barrier, settings
from solid_jobs.backends import Worker
from solid_jobs.catalog import Channel, QuarantinedTasks
from solid_jobs.timer import Timer
from solid_jobs.warm import WarmPool
from solid_jobs.warm.client import WarmClient
from tests.helpers import REDIS_URL, IsolatedTestCase, run_engine, run_loop, wait_for
from tests.support.fake_engine import FakeEngine, frame
from tests.support.jobs import CountedTask, EndsItsWorker, MarkedTask, NestsItsArguments, PutsAnObjectIntoItsEnvelope

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
OUTCOME = {"exception_message", "exception_type", "first_failed_ms", "last_failed_ms", "failure_count"}


class SupervisionTestCase(IsolatedTestCase):
    def setUp(self):
        directory = tempfile.mkdtemp(prefix="sj-parts-")
        self.addCleanup(shutil.rmtree, directory)
        self.file = os.path.join(directory, "marks")
        open(self.file, "w").close()

    def marks(self):
        with open(self.file) as file:
            return file.read().split()

    def server(self, config):
        config.requires = ["tests.support.jobs"]
        config.shutdown_timeout = 5
        server = Conductor(config, stop_grace=10.0).start()  # a slow machine needs seconds to end an interpreter
        self.addCleanup(server.stop)
        return server

    def degraded(self):
        return [payload for name, payload in self.observer.events if name == "worker.degraded"]


class ServerTest(SupervisionTestCase):
    def test_a_worker_that_ends_by_itself_is_announced_and_the_others_go_on(self):
        for unreadable, reason in ((False, "SystemExit: a defect"), (True, "EndOfWorker: (its message cannot be read)")):
            with self.subTest(reason):
                config = self.redis_config(concurrency=2)
                open(self.file, "w").close()
                server = self.server(config)
                self.assertTrue(server.running())
                job_id = EndsItsWorker.enqueue(unreadable)
                wait_for(self.degraded)  # the last thing that the server does about it
                self.assertFalse(server.running())
                [name] = server.degraded
                [line] = self.lines
                self.assertTrue(line.startswith(f"ERROR SolidJobs {name} has ended by itself while it was handling job {job_id} "
                                                f"(tests.support.jobs.EndsItsWorker): {reason}\n"), line)
                self.assertIn("in execute_task", line)
                [event] = self.degraded()
                kind, message = reason.split(": ")
                number = int(name.split()[1])
                self.assertEqual(event, {
                    "job_id": job_id, "queue": "default", "job_class": "tests.support.jobs.EndsItsWorker",
                    "node_id": config.identity, "component": name, "worker_id": number, "interpreter_id": number,
                    "error_class": kind, "error_message": message})
                MarkedTask.enqueue(self.file, "next")
                wait_for(lambda: self.marks() == ["next"])
                results = server.stop()
                self.assertEqual(sorted(result["status"] for result in results), ["crashed", "stopped"])
                self.assertEqual((server.running(), server.degraded, server.abandoned), (False, [name], []))
                [job] = Channel("default", config)
                self.assertEqual(job.id, job_id, "its claim goes back")
                self.redis = config.redis_pool
                self.redis.call("FLUSHDB")
                server.start()  # begins again
                self.assertEqual((server.running(), server.degraded), (True, []), self.lines)
                MarkedTask.enqueue(self.file, "again")
                wait_for(lambda: self.marks() == ["next", "again"])
                self.assertEqual([result["status"] for result in server.stop()], ["stopped", "stopped"])

    def test_a_worker_of_solid_engine_that_ends_by_itself_is_announced(self):
        engine = FakeEngine()
        self.addCleanup(engine.close)
        config = self.configure(redis_url="redis://127.0.0.1:1/0")
        config.ruby_command = ("/nonexistent",)
        config.backend = "solid_engine"
        config.url = engine.url
        server = self.server(config)
        job_id = EndsItsWorker.enqueue()
        wait_for(self.degraded)
        self.assertEqual((server.degraded, server.running()), (["worker solid_engine:0"], False))
        self.assertIn(f"worker solid_engine:0 has ended by itself while it was handling job {job_id} ", self.lines[-1])
        self.assertEqual([event["job_id"] for event in self.degraded()], [job_id])
        self.assertEqual(server.stop(), [{"status": "crashed"}])

    def test_every_other_part_that_ends_by_itself_is_announced(self):
        def ends(*_arguments):
            raise TypeError("a defect")

        def returns(*_arguments):
            return None

        for name, place in {"scheduler": (Timer, "run"), "heartbeat": (Conductor, "_keep_beating"),
                            "messages": (Conductor, "_read_messages"), "sidecars": (Conductor, "_keep_sidecars")}.items():
            for work, reason in ((ends, "TypeError: a defect"), (returns, "no error")):
                with self.subTest(name, reason=reason):
                    config = self.redis_config()
                    config.shutdown_timeout = 0.1
                    server = Conductor(config, stop_grace=0.5)
                    server._start_worker = lambda *_arguments: None
                    with mock.patch.object(*place, work):
                        server.start()
                        self.addCleanup(server.stop)
                        wait_for(lambda: server.degraded)
                    self.assertEqual((server.degraded, server.running()), ([name], False))
                    wait_for(self.degraded)
                    self.assertTrue(self.lines[0].startswith(f"ERROR SolidJobs {name} has ended by itself: {reason}\n"), self.lines)
                    error = {"error_class": "TypeError", "error_message": "a defect"} if work is ends else {}
                    self.assertEqual(self.degraded(), [{"node_id": config.identity, "component": name, **error}])
                    server.stop()
                    self.assertEqual((server.degraded, server.abandoned), ([name], []))

    def test_a_server_that_is_told_to_stop_is_not_degraded(self):
        server = self.server(self.redis_config(concurrency=2))
        CountedTask.enqueue("job", "exit")
        wait_for(lambda: self.redis.call("ZCARD", keyspace.RETRIES) == 1)
        server.quiet()
        self.assertTrue(server.running())
        self.assertEqual([result["status"] for result in server.stop()], ["stopped", "stopped"])
        self.assertEqual((server.running(), server.degraded, self.degraded(), self.lines), (False, [], [], []))


    def test_the_application_can_stop_the_server_from_the_event(self):
        for name in ("worker 0", "heartbeat"):
            started, stopped = threading.Event(), []

            def beats(server, *arguments, _original=Conductor._keep_beating):
                if name == "heartbeat":
                    started.wait(20)
                    raise TypeError("a defect")
                _original(server, *arguments)

            with self.subTest(name), mock.patch.object(Conductor, "_keep_beating", beats):
                server = self.server(self.redis_config())
                self.observer.instrument = lambda event, _: event == "worker.degraded" and stopped.append(server.stop())
                started.set()
                if name == "worker 0":
                    EndsItsWorker.enqueue()
                wait_for(lambda: stopped)
                self.assertEqual([result["status"] for result in stopped[0]], ["crashed" if name == "worker 0" else "stopped"])
                self.assertEqual((server.degraded, server.abandoned, len(self.lines)), ([name], [], 1), self.lines)
                self.assertEqual(server.stop(), [], "nothing is left to stop")

    def test_a_server_that_starts_again_at_once_has_nothing_left_of_the_start_before(self):
        keep_sidecars = Conductor._keep_sidecars

        def ends_late(server):
            keep_sidecars(server)
            time.sleep(0.3)

        with mock.patch.object(Conductor, "_keep_sidecars", ends_late):
            server = self.server(self.redis_config())
            server.stop()
            server.start()
            time.sleep(0.5)
            self.assertEqual((server.running(), server.degraded, self.lines), (True, [], []))


class CommandTest(SupervisionTestCase):
    def command(self, *arguments):
        environment = {**os.environ, "REDIS_URL": REDIS_URL, "PYTHONPATH": os.pathsep.join([os.path.join(ROOT, "src"), ROOT])}
        process = subprocess.Popen(
            [sys.executable, "-m", "solid_jobs", "-r", "tests.support.jobs", *arguments], env=environment, cwd=ROOT,
            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        self.addCleanup(self.end, process)
        return process

    @staticmethod
    def end(process):
        if process.poll() is None:
            process.kill()
        process.communicate()

    def test_the_command_ends_with_status_1_once_the_jobs_of_the_other_workers_have_ended(self):
        config = self.redis_config()
        process = self.command("-c", "2", "-t", "20")
        MarkedTask.enqueue(self.file, "slow", "wait", 2)
        wait_for(self.marks)
        EndsItsWorker.enqueue()
        output = process.communicate(timeout=40)[0].decode()
        self.assertEqual(process.returncode, 1, output)
        self.assertRegex(output, r"SolidJobs worker \d has ended by itself while it was handling job \S+ "
                                 r"\(tests\.support\.jobs\.EndsItsWorker\): SystemExit: a defect\n")
        self.assertRegex(output, r"solid-jobs ends with status 1 because of worker \d\n")
        self.assertEqual(config.redis_pool.call("GET", keyspace.PROCESSED), "1", output)
        ended = re.search(r"while it was handling job (\S+)", output)[1]
        self.assertEqual([job.id for job in Channel("default", config)], [ended], "its claim goes back")

    def test_the_command_ends_with_status_0_when_the_application_stops_the_server(self):
        self.redis_config()
        process = self.command("-r", "tests.support.stops_at_startup", "-c", "1")
        output = process.communicate(timeout=30)[0].decode()
        self.assertEqual(process.returncode, 0, output)
        self.assertNotIn("ERROR", output)


class OddJobsTest(SupervisionTestCase):
    """What another program has written, or what a task has done to its own job."""

    ODD = [{"max_failures": "many"}, {"max_failures": [3]}, {"max_failures": 3, "retry_within": "soon"},
           {"retry_within": 60, "first_failed_ms": "yesterday", "created_ms": "yesterday"}, "INFINITE"]

    @staticmethod
    def envelope(id, options):
        infinite = options == "INFINITE"
        job = {"id": id, "task": "tests.support.jobs.MarkedTask", "arguments": ["/dev/null", "odd", "fail"],
               "channel": "default", "created_ms": 1, **({"max_failures": 7} if infinite else options)}
        return json.dumps(job).replace('"max_failures": 7', '"max_failures": 1e999')

    def test_options_that_cannot_be_read_only_end_their_own_job(self):
        config = self.redis_config()
        ids = [f"odd-{index}" for index in range(len(self.ODD))]
        self.redis.call("SADD", keyspace.CHANNELS, "default")
        for id, options in zip(ids, self.ODD):
            self.redis.call("LPUSH", keyspace.channel("default"), self.envelope(id, options))
        MarkedTask.enqueue(self.file, "next")
        self.assertEqual(run_engine(config, self.marks), {"processed": 1, "failed": 5})
        discarded = [json.loads(member) for member in self.redis.call("ZRANGE", keyspace.DISCARDED, 0, -1)]
        self.assertEqual(sorted((job["id"], job["failure_count"]) for job in discarded), [(id, 1) for id in ids])
        self.assertEqual([line.split(", it is")[0] for line in self.lines],
                         [f"WARNING SolidJobs cannot read the retry options of job {id}" for id in ids])

    def test_options_that_cannot_be_read_only_end_their_own_job_in_solid_engine(self):
        engine = FakeEngine()
        self.addCleanup(engine.close)
        config = self.configure()
        config.backend = "solid_engine"
        config.url = engine.url
        for index, options in enumerate(self.ODD, start=1):
            engine.add(self.envelope(f"odd-{index}", options), id=index)
        engine.add(json.dumps({"id": "next", "task": "tests.support.jobs.MarkedTask", "arguments": [self.file, "next"],
                               "channel": "default"}), id=9)
        run_loop(Worker(config, "solid_engine", (("default", 1),)), lambda: engine.states()[-1] == "completed")
        self.assertEqual(engine.states(), ["dead"] * len(self.ODD) + ["completed"])
        self.assertEqual(sum("cannot read the retry options of job odd-" in line for line in self.lines), len(self.ODD))

    def test_a_number_of_failures_that_cannot_be_read_counts_as_zero(self):
        config = self.redis_config()
        self.redis.call("SADD", keyspace.CHANNELS, "default")
        self.redis.call("LPUSH", keyspace.channel("default"), self.envelope("odd", {"failure_count": "x", "max_failures": 1}))
        run_engine(config, lambda: self.redis.call("ZCARD", keyspace.RETRIES) == 1)
        self.assertEqual(json.loads(self.redis.call("ZRANGE", keyspace.RETRIES, 0, 0)[0])["failure_count"], 1)

    def test_a_planned_job_that_is_nested_too_deeply_does_not_hold_the_others(self):
        config = self.redis_config()
        MarkedTask.enqueue_after(0.001, self.file, "next")
        [planned] = self.redis.call("ZRANGE", keyspace.PLANNED, 0, -1)
        deep = {**json.loads(planned), "id": "deep", "arguments": "DEEP"}
        self.redis.call("ZADD", keyspace.PLANNED, 1, json.dumps(deep).replace('"DEEP"', "[" * 997 + "]" * 997))
        wait_for(lambda: Timer(config).enqueue_due() == 1)
        self.assertEqual([job.id for job in Channel("default", config)], [json.loads(planned)["id"]])
        self.assertEqual([task.reason for task in QuarantinedTasks(config)], ["invalid_envelope"])

    def test_a_job_that_json_refuses_after_its_run_is_stored_as_it_was_published(self):
        for task, argument in ((PutsAnObjectIntoItsEnvelope, "value"), (NestsItsArguments, {"value": 1})):
            with self.subTest(task):
                config = self.redis_config()
                task.enqueue(argument)
                published = publication_barrier.strip(json.loads(self.redis.call("LINDEX", keyspace.channel("default"), 0)))
                MarkedTask.enqueue(self.file, "next")
                run_engine(config, lambda: "next" in self.marks() and self.redis.call("ZCARD", keyspace.RETRIES) == 1)
                stored = json.loads(self.redis.call("ZRANGE", keyspace.RETRIES, 0, 0)[0])
                self.assertEqual(set(stored) - set(published), OUTCOME)
                self.assertEqual({key: stored[key] for key in published}, published)
                self.assertEqual((stored["failure_count"], stored["exception_message"]), (1, "boom"))
                open(self.file, "w").close()


class HelperThreadsTest(SupervisionTestCase):
    """The threads of the warm pool and of the leases: nobody would notice their end."""

    class Lacks:
        """A listener that lacks file descriptors for a moment."""

        def __init__(self, listener, times):
            self.listener = listener
            self.times = times

        def __getattr__(self, name):
            return getattr(self.listener, name)

        def accept(self):
            if self.times > 0:
                self.times -= 1
                raise OSError(24, "Too many open files")
            return self.listener.accept()

    def pool(self):
        config = self.redis_config()
        config.requires = ["tests.support.jobs"]
        pool = WarmPool({"enabled": True, "workers": 1, "startup_timeout": 60, "job_timeout": 20})
        pool.start(config.snapshot(for_warm_worker=True), [os.path.join(ROOT, "src"), ROOT])
        self.addCleanup(pool.stop)
        return pool

    def run_warm_job(self, pool, name):
        client = WarmClient(pool.socket_path, job_timeout=20)
        try:
            client.execute({"id": name, "task": "tests.support.jobs.WarmMarked", "arguments": [self.file, name],
                            "channel": "default"})
        finally:
            client.close()

    def test_the_warm_pool_goes_on_after_a_lack_of_file_descriptors_or_of_threads(self):
        pool = self.pool()
        with self.assertLogs("solid_jobs.warm", "ERROR") as log:
            pool._listener = self.Lacks(pool._listener, 2)
            self.run_warm_job(pool, "a")  # its connection is accepted by the call that waits already
            self.run_warm_job(pool, "b")
        self.assertEqual((self.marks(), len(log.output)), (["a", "b"], 1))
        self.assertIn("Too many open files", log.output[0])

    def test_a_warm_worker_is_replaced_even_when_the_first_attempt_lacks_file_descriptors(self):
        pool = self.pool()
        with mock.patch("solid_jobs.warm.supervisor.socket.socketpair",
                        side_effect=[OSError(24, "Too many open files"), socket.socketpair()]):
            with self.assertLogs("solid_jobs.warm", "WARNING"):
                pool._retire(pool._idle.get(), crashed=True)
                wait_for(lambda: pool.stats()["idle"] == 1, 60)
        self.run_warm_job(pool, "a")
        self.assertEqual(self.marks(), ["a"])

    def test_the_lease_of_a_job_is_extended_again_after_an_answer_that_makes_no_sense(self):
        engine = FakeEngine()
        self.addCleanup(engine.close)
        config = self.configure()
        config.backends = {"solid_engine": {"url": engine.url, "lease_ms": 300, "timeout": 1}}
        engine.answer("extend", lambda type, id, body: frame(type | 0x80, id, b"short"))
        job = engine.add(json.dumps({"id": "slow", "task": "tests.support.jobs.MarkedTask", "channel": "default",
                                     "arguments": [self.file, "slow", "wait", 1.2]}))
        run_loop(Worker(config, "solid_engine", (("default", 1),)), lambda: job.state == "completed")
        self.assertGreaterEqual(job.extended, 1)
        self.assertEqual([line.split(", trying")[0] for line in self.lines],
                         ["WARNING SolidJobs could not extend the lease of job slow"])


def tearDownModule():
    settings.reset()
    gateway.shutdown()


if __name__ == "__main__":
    unittest.main()
