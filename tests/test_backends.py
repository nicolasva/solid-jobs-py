"""The choice of the storage, channel by channel."""
import json
import os
import re
import signal
import threading
import time
import unittest
import warnings
import zlib
from urllib.parse import urlsplit

from solid_jobs import Blueprint, ConfigurationError, NotSupported, backends, gateway, keyspace, settings
from solid_jobs.catalog import Channel
from solid_jobs.timer import Timer
from tests.helpers import REDIS_URL, IsolatedTestCase, wait_for
from tests.support.fake_engine import FakeEngine
from tests.support.jobs import RecordTask

OTHER_DATABASE = re.sub(r"/\d+$", "/14", REDIS_URL)


class ChoiceTest(IsolatedTestCase):
    def setUp(self):
        self.configure()

    def test_without_a_choice_every_channel_stays_in_redis(self):
        config = Blueprint(redis_url=REDIS_URL, channels=["a", ("b", 3)])
        self.assertFalse(config.routed())
        self.assertEqual((config.redis_channel_entries, config.engine_channel_entries), ([("a", 1), ("b", 3)], []))
        self.assertIsNone(config.engine_backend)
        self.assertIsInstance(config.backend_adapter_for("a"), backends.Redis)

    def test_the_backend_is_chosen_for_all_channels_or_channel_by_channel(self):
        config = Blueprint(channels=["critical", "default", ("bulk", 2)])
        config.backends = {
            "redis": {"adapter": "solid_redis", "url": "redis://localhost:6379"},
            "engine": {"adapter": "solid_engine", "url": "tcp://127.0.0.1:7777", "lease_ms": 5_000,
                       "channel_ids": {"bulk_mail": 7}},
        }
        config.channel_backends = {"default": "engine", "bulk": "engine"}
        self.assertTrue(config.routed())
        self.assertEqual(config.redis_channel_entries, [("critical", 1)])
        self.assertEqual(config.engine_channel_entries, [("default", 1), ("bulk", 2)])
        adapter = config.engine_backend
        self.assertIsInstance(adapter, backends.SolidEngine)
        self.assertEqual((adapter.lease_ms, adapter.channel_id("bulk_mail")), (5_000, 7))
        self.assertIs(config.backend_adapter_for("bulk"), adapter)
        self.assertIsNot(config.build_backend("engine"), adapter)

        config.gateway_socket = "/nonexistent"
        copy = Blueprint.from_snapshot(config.snapshot())
        self.assertEqual((copy.backend_name_for("bulk"), copy.engine_backend.lease_ms), ("engine", 5_000))
        self.assertEqual((copy.redis_channel_entries, copy.engine_channel_entries),
                         (config.redis_channel_entries, config.engine_channel_entries))

        config.backend, config.url = "solid_engine", "unix:///tmp/none.sock"
        self.assertEqual(config.redis_channel_entries, [])
        config.close()

    def test_a_wrong_choice_is_reported_at_once(self):
        config = Blueprint()
        config.backend = "solid_engine"
        with self.assertRaisesRegex(ConfigurationError, "needs a url"):
            config.engine_backend
        config.url = "http://example.org"
        with self.assertRaisesRegex(ConfigurationError, "unsupported SolidEngine url scheme"):
            config.engine_backend
        config.backend = "postgres"
        with self.assertRaisesRegex(ConfigurationError, "unknown backend adapter 'postgres'"):
            config.backend_adapter_for("default")
        config.backends = {"engine": {"adapter": "solid_engine", "url": "tcp://127.0.0.1:1", "lease": 3}}
        with self.assertRaisesRegex(ConfigurationError, "unknown option of SolidEngine backend 'engine'"):
            config.backend_adapter("engine")


class RoutingTest(IsolatedTestCase):
    def setUp(self):
        self.engine = FakeEngine()
        self.addCleanup(self.engine.close)

    def test_jobs_go_to_the_storage_of_their_channel(self):
        self.redis_config()
        self.config.backends = {"engine": {"adapter": "solid_engine", "url": self.engine.url}}
        self.config.channel_backends = {"bulk": "engine"}
        job_id = RecordTask.with_options(channel="bulk", max_failures=4).enqueue(1)
        RecordTask.enqueue(2)
        RecordTask.with_options(channel="bulk", delay=60).enqueue(3)
        RecordTask.with_options(channel="bulk", retry_within=60).enqueue(4)
        self.assertEqual((Channel("default", self.config).size(), Channel("bulk", self.config).size()), (1, 0))
        first, planned, unbounded = self.engine.jobs
        envelope = json.loads(first.payload)
        self.assertEqual((envelope["id"], envelope["task"], envelope["arguments"], envelope["channel"]),
                         (job_id, "tests.support.jobs.RecordTask", [1], "bulk"))
        self.assertTrue(envelope["queued_ms"] and envelope["created_ms"])
        self.assertEqual((first.channel, first.max_attempts, first.delay_ms), (zlib.crc32(b"bulk") % 65_535 + 1, 5, 0))
        self.assertTrue(59_000 < planned.delay_ms <= 60_000, planned.delay_ms)
        self.assertNotIn("run_at", json.loads(planned.payload))
        self.assertEqual(unbounded.max_attempts, 0)
        self.assertEqual(self.observer.names().count("enqueued"), 4)

    def test_with_solid_engine_only_a_publication_needs_neither_redis_nor_ruby(self):
        self.configure(redis_url="redis://127.0.0.1:1/0")
        self.config.backend, self.config.url = "solid_engine", self.engine.url
        self.config.ruby_command = ("/nonexistent",)
        RecordTask.enqueue_many([[1], [2], [3]])
        self.assertEqual(len(self.engine.jobs), 3)
        self.assertIsNone(self.config._redis_pool)

    def test_a_push_whose_reply_is_lost_says_that_its_outcome_is_unknown(self):
        self.configure()
        self.config.backend, self.config.url = "solid_engine", self.engine.url
        self.engine.answer("push", "close", after=True)
        with self.assertRaises(backends.SolidEngineConnectionError) as raised:
            RecordTask.enqueue(1)
        self.assertEqual((raised.exception.outcome_unknown, len(self.engine.jobs)), (True, 1), "it is not sent again")
        self.engine.close()
        with self.assertRaises(backends.SolidEngineConnectionError) as raised:
            RecordTask.enqueue(1)
        self.assertFalse(raised.exception.outcome_unknown)

    def test_a_process_forked_during_a_request_has_its_own_connection(self):
        """gunicorn --preload, multiprocessing with "fork"."""
        self.configure()
        self.config.backend, self.config.url = "solid_engine", self.engine.url
        silent = self.engine.answer("ping", "silence")
        self.config.engine_backend.timeout = 1.5
        parent = threading.Thread(target=lambda: self.assertRaises(backends.SolidEngineConnectionError,
                                                                   self.config.engine_backend.ping))
        parent.start()
        wait_for(lambda: silent.hits == 1)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", DeprecationWarning)  # this process has threads: that is the point
            child = os.fork()
        if child == 0:
            status = 1
            signal.alarm(5)  # ends a child that waits for ever
            try:
                status = 0 if RecordTask.enqueue(1) else 1
            finally:
                os._exit(status)
        self.assertEqual(os.waitpid(child, 0)[1], 0)
        parent.join()
        self.assertEqual(len(self.engine.jobs), 1)

    def test_both_adapters_keep_the_same_contract_and_say_what_they_cannot_do(self):
        self.redis_config()
        self.config.backends = {"engine": {"adapter": "solid_engine", "url": self.engine.url}}
        job = {"task": "Record", "arguments": [1], "channel": "default"}
        for name in ("redis", "engine"):
            adapter = self.config.backend_adapter(name)
            self.assertIsInstance(adapter, backends.Base)
            result = adapter.enqueue(job)
            self.assertFalse(result["duplicate"])
            claim = adapter.claim("default")
            self.assertEqual((claim.id, claim.channel, claim.envelope["arguments"], claim.attempt),
                             (result["id"], "default", [1], 1), name)
            adapter.ack(claim)
            self.assertIsNone(adapter.claim("default"))
            self.assertTrue(adapter.supports("scheduling"))
            self.assertEqual(adapter.recover(), 0)
        redis = self.config.backend_adapter("redis")
        self.assertFalse(redis.supports("get_job") or redis.supports("deduplication"))
        with self.assertRaises(NotSupported):
            redis.get_job("x")
        with self.assertRaises(NotSupported):
            redis.fail_job(None)
        self.assertTrue(self.config.backend_adapter("engine").supports("lease_extension"))

        redis.enqueue({"task": "Record", "arguments": [2]})
        redis.retry_job(redis.claim("default"), delay=30)
        redis.schedule({"task": "Record", "arguments": [3]}, time.time() + 30)
        self.assertEqual((self.redis.call("ZCARD", keyspace.RETRIES), self.redis.call("ZCARD", keyspace.PLANNED)), (1, 1))

    def test_a_second_redis_has_its_own_jobs_and_the_same_one_under_another_url_stays_the_primary_one(self):
        self.redis_config()
        port = urlsplit(REDIS_URL).port
        self.config.backends = {
            "other": {"adapter": "redis", "url": OTHER_DATABASE},
            "same": {"adapter": "redis", "url": f"redis://127.1:{port}/15"},
        }
        self.config.channel_backends = {"elsewhere": "other", "here": "same"}
        other = self.config.backend_adapter("other").config.redis_pool
        other.call("FLUSHDB")
        RecordTask.with_options(channel="elsewhere").enqueue(1)
        RecordTask.with_options(channel="here").enqueue(2)
        length = lambda redis, channel: redis.call("LLEN", keyspace.channel(channel))
        self.assertEqual((length(other, "elsewhere"), length(self.redis, "elsewhere"), length(self.redis, "here")), (1, 0, 1))

        for channel in ("elsewhere", "here"):
            job = {"id": channel, "task": "Record", "arguments": [], "channel": channel}
            self.redis.call("ZADD", keyspace.PLANNED, 1, json.dumps(job))
        self.assertEqual(Timer(self.config).enqueue_due(), 1)
        self.assertEqual((length(self.redis, "here"), self.redis.call("ZCARD", keyspace.PLANNED)), (2, 1),
                         "the job of the other Redis is held")
        self.assertEqual(self.redis.call("KEYS", f"{keyspace.PROBE_PREFIX}*"), [])
        other.call("FLUSHDB")

    def test_the_default_backend_can_be_a_redis_with_its_own_url(self):
        self.redis_config()
        self.config.backends = {"main": {"adapter": "redis", "url": OTHER_DATABASE}}
        self.config.backend = "main"
        other = self.config.backend_adapter("main").config.redis_pool
        other.call("FLUSHDB")
        RecordTask.enqueue(1)
        self.assertEqual((other.call("LLEN", keyspace.channel("default")), Channel("default", self.config).size()), (1, 0))
        other.call("FLUSHDB")


def tearDownModule():
    settings.reset()
    gateway.shutdown()


if __name__ == "__main__":
    unittest.main()
