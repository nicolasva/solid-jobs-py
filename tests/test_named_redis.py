"""A Redis of ``backends`` with its own ``url``. The jobs go where the configuration says. A server only reads the Redis of
``redis_url``: it does not start with a channel whose jobs it would never run."""
import json
import os
import re
import subprocess
import sys
import tempfile
import unittest
from urllib.parse import urlsplit

from solid_jobs import Conductor, ConfigurationError, keyspace
from solid_jobs.blueprint import Blueprint
from solid_jobs.claim import Claim
from solid_jobs.errors import RedisConnectionError
from tests.helpers import REDIS_URL, IsolatedTestCase, wait_for
from tests.support.jobs import DONE_KEY, RecordTask

ROOT = os.path.join(os.path.dirname(__file__), "..")
OTHER_DATABASE = re.sub(r"/\d+$", "/14", REDIS_URL)
SAME_DATABASE = f"redis://127.1:{urlsplit(REDIS_URL).port}/15"
CHOICES = ("a route", "the default backend")
READY = keyspace.channel("default")


def with_user(url):
    return url.replace("://", "://reader:secret@")


class NamedRedisTest(IsolatedTestCase):
    def choose(self, choice, url):
        """A named Redis is used by default, or for the channel only."""
        config = self.redis_config()
        config.requires = ["tests.support.jobs"]
        config.backends = {"main": {"adapter": "redis", "url": url}}
        if choice == "a route":
            config.channel_backends = {"default": "main"}
        else:
            config.backend = "main"
        return config

    def other_redis(self):
        """The connection of the backend, to an empty Redis."""
        own = Blueprint(redis_url=OTHER_DATABASE)
        own.redis_pool.call("FLUSHDB")
        self.addCleanup(own.close)
        self.addCleanup(own.redis_pool.call, "FLUSHDB")
        return self.config.backend_adapter("main").config.redis_pool

    def assert_runs_a_job(self, server):
        RecordTask.enqueue("done")
        server.start()
        try:
            wait_for(lambda: self.config.redis_pool.call("SISMEMBER", DONE_KEY, "done") == 1)
        finally:
            server.stop()

    def test_a_server_refuses_a_channel_that_it_would_never_run(self):
        for choice in CHOICES:
            with self.subTest(choice):
                config = self.choose(choice, OTHER_DATABASE)
                starts = []
                config.on("startup", starts.append)
                server = Conductor(config, stop_grace=3.0)
                try:
                    with self.assertRaises(ConfigurationError) as refusal:
                        server.start()
                finally:
                    server.stop()
                self.assertIn(f"default (backend main, {OTHER_DATABASE})", str(refusal.exception))
                self.assertIn(f"reads {REDIS_URL} ", str(refusal.exception))
                self.redis = config.redis_pool
                self.assertEqual((starts, self.redis.call("KEYS", "*")), ([], []), "it must leave nothing behind")

                config.backends, config.backend, config.channel_backends = {}, "redis", {}
                self.assert_runs_a_job(server)

    def test_a_server_runs_the_jobs_of_its_redis_under_another_address(self):
        for choice in CHOICES:
            with self.subTest(choice):
                self.assert_runs_a_job(Conductor(self.choose(choice, SAME_DATABASE), stop_grace=3.0))
                self.assertEqual(self.lines, [])

    def test_a_server_starts_when_the_two_redis_cannot_be_compared(self):
        for reason, url in (("NOPERM", with_user(SAME_DATABASE)), ("RedisConnectionError", "redis://127.0.0.1:1/15")):
            with self.subTest(reason):
                config = self.choose("the default backend", url)
                self.redis.call("ACL", "SETUSER", "reader", "on", ">secret", "+@all", "~solid_jobs:[^p]*")
                Conductor(config, stop_grace=3.0).start().stop()
                [warning] = [line for line in self.lines if "could not compare the keyspace of Redis backend main" in line]
                self.assertRegex(warning, f"{reason}.* does not run its jobs")

    def test_a_channel_of_another_server_does_not_keep_this_one_from_starting(self):
        config = self.choose("a route", OTHER_DATABASE)
        config.channel_backends = {"elsewhere": "main"}
        self.assert_runs_a_job(Conductor(config, stop_grace=3.0))
        self.assertEqual(self.lines, [])

    def test_the_refusal_does_not_show_a_password(self):
        config = self.choose("the default backend", with_user(OTHER_DATABASE))
        self.redis.call("ACL", "SETUSER", "reader", "on", ">secret", "+@all", "~*")
        with self.assertRaises(ConfigurationError) as refusal:
            Conductor(config).start()
        self.assertIn(OTHER_DATABASE, str(refusal.exception))
        self.assertNotRegex(str(refusal.exception) + str(self.lines), "reader|secret")

    def test_the_command_says_why_it_does_not_start(self):
        with tempfile.TemporaryDirectory() as directory:
            with open(os.path.join(directory, "named_app.py"), "w", encoding="utf-8") as application:
                application.write("import solid_jobs\nconfig = solid_jobs.configure()\n"
                                  f"config.backends = {{'main': {{'adapter': 'redis', 'url': {OTHER_DATABASE!r}}}}}\n"
                                  "config.backend = 'main'\n")
            env = {**os.environ, "PYTHONPATH": os.pathsep.join([os.path.join(ROOT, "src"), directory])}
            result = subprocess.run(
                [sys.executable, "-m", "solid_jobs", "-r", "named_app", "-c", "1", "--redis-url", REDIS_URL],
                env=env, capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertRegex(result.stderr, r"This server only reads .* default \(backend main, .*\)")

    def test_a_job_of_a_named_redis_does_not_start_before_its_events_are_out(self):
        for choice in CHOICES:
            with self.subTest(choice):
                config = self.choose(choice, OTHER_DATABASE)
                other = self.other_redis()
                reader = Claim(config.backend_adapter("main").config.scoped_to("default"), identity="host:1:x", processor_id=0)
                early = []

                class During:
                    def instrument(self, name, payload=None):
                        if name == "job.journaled":
                            early.append(reader.next())

                config.instrumenter = During()
                job = RecordTask.enqueue(1)
                self.assertEqual(early, [None], "taken before its events")
                self.assertEqual(reader.next().envelope["id"], job)
                self.assertEqual(other.call("LLEN", READY), 0)

    def test_a_publication_to_a_named_redis_is_a_success_whatever_happens_to_the_release_of_its_barrier(self):
        """The job is stored by then: an error would make the caller publish it again."""
        config = self.choose("the default backend", OTHER_DATABASE)
        adapter = config.backend_adapter("main")
        other = self.other_redis()

        def refuse(*command):
            raise RedisConnectionError("release refused")

        other.idempotent_call = refuse
        ids = [RecordTask.enqueue(1), adapter.enqueue({"task": "RecordTask", "arguments": [2]})["id"]]
        self.assertEqual([json.loads(raw)["id"] for raw in reversed(other.call("LRANGE", READY, 0, -1))], ids)
        self.assertEqual(len(self.lines), 2)
        for line in self.lines:
            self.assertRegex(line, "barrier release failed.*release refused")


if __name__ == "__main__":
    unittest.main()
