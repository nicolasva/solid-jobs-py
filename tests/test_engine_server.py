"""Whole servers on a real SolidEngine (set SOLID_ENGINE_BIN)."""
import json
import os
import signal
import subprocess
import sys
import time
import unittest

from solid_jobs import Conductor, backends, gateway, keyspace, settings
from tests.helpers import REDIS_URL, IsolatedTestCase, wait_for
from tests.support.jobs import MarkedTask, RecordTask, WarmMarked
from tests.support.solid_engine import SolidEngineServer, needs_engine

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
NOWHERE = "redis://127.0.0.1:1/0"


@needs_engine
class EngineServerTest(IsolatedTestCase):
    def engine_only(self, durable=False, **options):
        """A configuration for which Redis and Ruby do not exist."""
        self.engine = SolidEngineServer(durable=durable)
        self.addCleanup(self.engine.close)
        config = self.configure(redis_url=NOWHERE, concurrency=2)
        for name, value in {"backend": "solid_engine", "url": self.engine.url, "ruby_command": ("/nonexistent",),
                            "requires": ["tests.support.jobs"], **options}.items():
            setattr(config, name, value)
        return config

    def server(self, **options):
        server = Conductor(self.config, **options).start()
        self.addCleanup(server.stop)
        return server

    def count(self, line):
        return self.engine.marks().count(line)

    def state(self, job_id):
        return self.config.engine_backend.job(job_id)["state"]

    def test_a_server_with_solid_engine_only_runs_without_redis_and_without_ruby(self):
        self.engine_only()
        MarkedTask.enqueue_many([[self.engine.file, f"job-{index}"] for index in range(50)])
        MarkedTask.enqueue_after(0.3, self.engine.file, "later")
        failing = MarkedTask.enqueue(self.engine.file, "failing", "fail")
        server = self.server()
        wait_for(lambda: len(set(self.engine.marks())) == 52 and self.state(failing) == "dead")
        self.assertEqual(self.count("failing"), 2)
        self.assertIsNone(server.next_control_signal())
        results = server.stop()
        self.assertEqual([result["status"] for result in results], ["stopped", "stopped"])
        self.assertEqual((sum(result["processed"] for result in results), sum(result["failed"] for result in results)), (51, 2))
        self.assertEqual(self.config.engine_backend.stats()["claimed"], 0)
        self.assertEqual((self.config._redis_pool, self.lines), (None, []))

    def test_one_server_serves_the_channels_of_both_storages(self):
        self.engine = SolidEngineServer()
        self.addCleanup(self.engine.close)
        config = self.redis_config(concurrency=2, channels=["critical", "bulk"])
        config.requires = ["tests.support.jobs"]
        config.backends = {"engine": {"adapter": "solid_engine", "url": self.engine.url}}
        config.channel_backends = {"bulk": "engine"}
        RecordTask.with_options(channel="critical").enqueue("redis")
        MarkedTask.with_options(channel="bulk").enqueue(self.engine.file, "engine")
        server = self.server()
        wait_for(lambda: self.redis.call("SISMEMBER", "test:done", "redis") == 1 and self.count("engine") == 1)
        node = json.loads(self.redis.call("HGET", keyspace.node(config.identity), "info"))
        self.assertEqual(node["channels"], ["critical"])
        self.assertEqual([result["status"] for result in server.stop()], ["stopped"] * 4)
        self.assertEqual(self.lines, [])

    def test_a_job_of_an_engine_worker_can_publish_to_a_redis_channel(self):
        ruby = tuple(os.environ.get("SOLID_JOBS_RUBY", "ruby").split())
        self.engine_only(redis_url=REDIS_URL, ruby_command=ruby, channel_backends={"redis-channel": "redis"})
        self.config.redis_pool.call("FLUSHDB")
        for line in ("p1", "p2", "p3", "p4"):
            MarkedTask.enqueue(self.engine.file, line, "publish")
        self.server()
        length = lambda: self.config.redis_pool.call("LLEN", keyspace.channel("redis-channel"))
        wait_for(lambda: len(set(self.engine.marks())) == 4 and length() == 4)
        self.assertEqual(len(gateway._managed), 1, "one sidecar for all workers")

    def test_the_lease_of_a_job_that_computes_is_extended(self):
        self.engine_only(backends={"solid_engine": {"lease_ms": 2000}})
        job_id = MarkedTask.enqueue(self.engine.file, "spin", "spin", 5)
        self.server()
        wait_for(lambda: self.state(job_id) == "completed")
        self.assertEqual(self.count("spin"), 1)

    def test_a_job_that_outlives_the_stop_is_interrupted_and_ready_again_at_once(self):
        self.engine_only(shutdown_timeout=0.3)
        long = MarkedTask.enqueue(self.engine.file, "long", "spin", 60)
        short = MarkedTask.enqueue(self.engine.file, "short", "wait", 0.2)
        server = self.server(stop_grace=10.0)
        wait_for(lambda: len(set(self.engine.marks())) == 2)
        begun = time.monotonic()
        results = server.stop()
        self.assertLess(time.monotonic() - begun, 10)
        self.assertEqual(([result["status"] for result in results], server.abandoned), (["stopped", "stopped"], []))
        self.assertEqual((self.state(short), self.state(long)), ("completed", "ready"))

    def test_jobs_and_workers_survive_the_end_of_a_durable_engine(self):
        self.engine_only(durable=True)
        server = self.server()
        MarkedTask.enqueue(self.engine.file, "before")
        wait_for(lambda: self.count("before") == 1)
        self.engine.end(signal.SIGKILL)
        with self.assertRaises(backends.SolidEngineConnectionError):
            MarkedTask.enqueue(self.engine.file, "refused")
        self.engine.boot()
        MarkedTask.enqueue(self.engine.file, "after")
        wait_for(lambda: self.count("after") == 1)
        self.assertEqual([result["status"] for result in server.stop()], ["stopped", "stopped"])

    def test_a_warm_job_can_come_from_solid_engine(self):
        self.engine_only(warm_requires=["tests.support.jobs"], warm_pool={"enabled": True, "workers": 1})
        job_id = WarmMarked.enqueue(self.engine.file, "warm")
        self.server()
        wait_for(lambda: self.state(job_id) == "completed")
        self.assertEqual(self.count("warm"), 1)

    def test_the_command_chooses_solid_engine_through_its_options_or_through_a_file(self):
        choices = {
            "options": (lambda url: ["--backend", "solid_engine", "--engine-url", url], None),
            "jobs.json": (None, lambda url: json.dumps({"channel_backends": {"default": "engine"}, "backends": {
                "engine": {"adapter": "solid_engine", "url": url}}})),
            "jobs.toml": (None, lambda url: f'backend = "solid_engine"\nengine_url = "{url}"\n'),
        }
        for name, (options, content) in choices.items():
            with self.subTest(name):
                self.engine_only()
                MarkedTask.enqueue(self.engine.file, "cli")
                arguments = ["-r", "tests.support.jobs", "-c", "1"]
                if options:
                    arguments += options(self.engine.url)
                else:
                    path = os.path.join(self.engine.directory, name)
                    with open(path, "w") as file:
                        file.write(content(self.engine.url))
                    arguments += ["-C", path]
                environment = {**os.environ, "REDIS_URL": NOWHERE, "SOLID_JOBS_RUBY": "/nonexistent",
                               "PYTHONPATH": os.pathsep.join([os.path.join(ROOT, "src"), ROOT])}
                process = subprocess.Popen([sys.executable, "-m", "solid_jobs", *arguments], env=environment, cwd=ROOT,
                                           stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
                try:
                    wait_for(lambda: self.count("cli") == 1 or process.poll() is not None)
                finally:
                    process.send_signal(signal.SIGTERM)
                    output = process.communicate(timeout=20)[0].decode()
                self.assertEqual((process.returncode, self.count("cli")), (0, 1), output)
                self.assertRegex(output, r"started: channels default \((solid_)?engine\)")
                self.assertNotRegex(output, "WARNING|ERROR|Traceback")


def tearDownModule():
    settings.reset()
    gateway.shutdown()


if __name__ == "__main__":
    unittest.main()
