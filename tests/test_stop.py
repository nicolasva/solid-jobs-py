"""The end of a server: one deadline for all, no job lost or run twice, and an exit status that tells the truth."""
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest

from solid_jobs import Conductor, Error, gateway, keyspace, settings
from solid_jobs.catalog import Channel, Nodes
from tests.helpers import REDIS_URL, IsolatedTestCase, wait_for
from tests.support.jobs import MarkedTask, RecordTask, WarmMarked

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))


class StopTest(IsolatedTestCase):
    def setUp(self):
        directory = tempfile.mkdtemp(prefix="sj-stop-")
        self.addCleanup(shutil.rmtree, directory)
        self.file = os.path.join(directory, "marks")
        open(self.file, "w").close()

    def marks(self):
        with open(self.file) as file:
            return file.read().split()

    def boot(self, **options):
        config = self.redis_config()
        config.requires = ["tests.support.jobs"]
        config.shutdown_timeout = 0.4
        for name, value in options.items():
            setattr(config, name, value)
        return config

    def server(self, stop_grace=10.0):  # a slow machine needs seconds to end an interpreter
        server = Conductor(self.config, stop_grace=stop_grace).start()
        self.addCleanup(server.stop)
        return server

    def node_keys(self):
        return self.redis.call("KEYS", f"{keyspace.PREFIX}:node:*")

    def command(self, *arguments):
        environment = {**os.environ, "REDIS_URL": REDIS_URL, "PYTHONPATH": os.pathsep.join([os.path.join(ROOT, "src"), ROOT])}
        process = subprocess.Popen(
            [sys.executable, "-m", "tests.support.quick_stop", "-r", "tests.support.jobs", "-c", "1", *arguments],
            env=environment, cwd=ROOT, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            start_new_session=True)
        self.addCleanup(self.end, process)
        return process

    @staticmethod
    def end(process):
        if process.poll() is None:
            process.kill()
        process.communicate()

    def test_a_job_that_outlives_the_stop_is_interrupted_and_goes_back_to_its_channel_at_once(self):
        self.boot(concurrency=2)
        MarkedTask.enqueue(self.file, "endless", "spin", 60)
        MarkedTask.enqueue(self.file, "short", "wait", 0.3)
        server = self.server()
        wait_for(lambda: len(self.marks()) == 2)
        begun = time.monotonic()
        results = server.stop()
        self.assertLess(time.monotonic() - begun, 10)
        self.assertEqual([result["status"] for result in results], ["stopped", "stopped"])
        self.assertEqual(sorted(result["processed"] for result in results), [0, 1])
        self.assertEqual(server.abandoned, [])
        self.redis = self.config.redis_pool
        [job] = Channel("default", self.config)
        self.assertEqual((job.arguments[1], self.node_keys()), ("endless", []))

    def test_a_worker_that_cannot_be_ended_is_reported_and_keeps_its_job_until_the_node_has_gone(self):
        self.boot()
        MarkedTask.enqueue(self.file, "blocked", "block", 3)
        server = self.server(stop_grace=0.3)
        wait_for(self.marks)
        begun = time.monotonic()
        self.assertEqual(server.stop(), [{"status": "abandoned"}])
        self.assertLess(time.monotonic() - begun, 2)
        self.assertEqual(server.abandoned, ["worker 0"])
        self.assertEqual(Channel("default", self.config).size(), 0, "another server would run it at the same time")
        with self.assertRaisesRegex(Error, "cannot start again.*worker 0"):
            server.start()
        time.sleep(2)  # the job ends, and its worker with it

    def test_the_command_ends_with_status_0_after_a_job_that_was_interrupted_and_does_not_wait_for_a_blocked_one(self):
        for what, status in (("spin", 0), ("block", 1)):
            with self.subTest(what):
                self.boot()
                open(self.file, "w").close()
                MarkedTask.enqueue(self.file, what, what, 40)
                process = self.command("-t", "0.2")
                wait_for(self.marks)
                begun = time.monotonic()
                process.send_signal(signal.SIGTERM)
                output = process.communicate(timeout=30)[0].decode()
                self.assertEqual(process.returncode, status, output)
                self.assertLess(time.monotonic() - begun, 20)

    def test_a_signal_that_reaches_all_the_processes_at_once_leaves_no_finished_job_without_its_confirmation(self):
        for number in (signal.SIGTERM, signal.SIGINT):  # systemd and Heroku, Ctrl-C
            with self.subTest(number):
                self.boot()
                open(self.file, "w").close()
                MarkedTask.enqueue(self.file, "last", "wait", 0.5)
                process = self.command("-t", "5")
                wait_for(self.marks)
                os.killpg(process.pid, number)
                output = process.communicate(timeout=15)[0].decode()
                self.assertEqual(process.returncode, 0, output)
                self.assertEqual(self.node_keys(), [], "the job would run again")
                self.assertEqual(self.redis.call("GET", keyspace.PROCESSED), "1")

    def test_a_signal_that_reaches_all_the_processes_at_once_does_not_cut_a_warm_job(self):
        self.boot()
        WarmMarked.enqueue(self.file, "warm", "wait", 0.7)
        process = self.command("-t", "5", "--warm-workers", "1", "--warm-require", "tests.support.jobs")
        wait_for(self.marks)
        os.killpg(process.pid, signal.SIGTERM)
        output = process.communicate(timeout=20)[0].decode()
        self.assertEqual(process.returncode, 0, output)
        self.assertEqual(self.redis.call("ZCARD", keyspace.DISCARDED), 0, output)
        self.assertEqual((self.node_keys(), self.redis.call("GET", keyspace.PROCESSED)), ([], "1"))

    def test_a_second_signal_does_not_cut_the_job_in_progress(self):
        warm = ("--warm-workers", "1", "--warm-require", "tests.support.jobs")
        for task, options, numbers in (
            (MarkedTask, (), (signal.SIGINT, signal.SIGTERM)),  # foreman, for one Ctrl-C
            (WarmMarked, warm, (signal.SIGTERM, signal.SIGINT)),
        ):
            with self.subTest(task.__name__):
                self.boot()
                open(self.file, "w").close()
                task.enqueue(self.file, "last", "wait", 2)
                process = self.command("-t", "10", *options)
                wait_for(self.marks)
                for number in numbers:
                    os.killpg(process.pid, number)
                    time.sleep(0.3)
                output = process.communicate(timeout=30)[0].decode()
                self.assertEqual(process.returncode, 0, output)
                self.assertEqual(self.node_keys(), [], "the job would run again")
                self.assertEqual(self.redis.call("GET", keyspace.PROCESSED), "1", output)

    def test_the_command_obeys_the_signals_that_are_sent_to_its_node(self):
        self.boot()
        process = self.command()
        [node] = wait_for(lambda: list(Nodes(self.config)))
        RecordTask.enqueue("ran")
        wait_for(lambda: self.redis.call("SISMEMBER", "test:done", "ran") == 1)
        node.request_control("shutdown")
        output = process.communicate(timeout=15)[0].decode()
        self.assertEqual(process.returncode, 0, output)

    def test_a_start_that_fails_says_why_and_has_run_no_job(self):
        self.boot(concurrency=2, requires=["tests.support.jobs", "tests.support.broken"])
        MarkedTask.enqueue(self.file, "early")
        server = Conductor(self.config, stop_grace=2.0)
        with self.assertRaisesRegex(Error, "worker 0 failed to boot: RuntimeError: no such setting"):
            server.start()
        self.assertEqual((self.marks(), server.abandoned, server.stop()), ([], [], []))
        self.assertEqual(self.config.redis_pool.call("LLEN", keyspace.channel("default")), 1)
        self.config.requires = ["tests.support.jobs"]
        server.start()
        self.addCleanup(server.stop)
        wait_for(self.marks)

    def test_a_thread_that_a_job_has_left_does_not_hold_the_stop_for_ever(self):
        self.boot()
        MarkedTask.enqueue(self.file, "left", "thread", 4)
        server = self.server(stop_grace=0.5)
        wait_for(lambda: self.redis.call("LLEN", keyspace.channel("default")) == 0 and self.marks())
        time.sleep(0.3)
        begun = time.monotonic()
        server.stop()
        self.assertLess(time.monotonic() - begun, 2.5)
        self.assertEqual(server.abandoned, ["worker 0"])
        time.sleep(3)

    def test_what_the_workers_have_done_is_counted(self):
        self.boot(concurrency=2, shutdown_timeout=5.0)
        RecordTask.enqueue_many([[index] for index in range(30)])
        server = self.server()
        wait_for(lambda: self.redis.call("SCARD", "test:done") == 30)
        results = server.stop()
        self.assertEqual((sum(result["processed"] for result in results), sum(result["failed"] for result in results)), (30, 0))
        redis = self.config.redis_pool
        self.assertEqual((redis.call("GET", keyspace.PROCESSED), redis.call("KEYS", f"{keyspace.PREFIX}:node:*")), ("30", []))


def tearDownModule():
    settings.reset()
    gateway.shutdown()


if __name__ == "__main__":
    unittest.main()
