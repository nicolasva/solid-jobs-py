import json
import os
import socket
import sys
import time
import unittest

from solid_jobs import IntegrityCheck, InvalidArgumentError, Task, keyspace
from solid_jobs.catalog import Channel
from solid_jobs.claim import Claim
from solid_jobs.failure_policy import FailurePolicy
from solid_jobs.recovery import call as recover
from solid_jobs.timer import Timer
from tests.helpers import IsolatedTestCase, RedisTestCase, run_engine
from tests.support.crashy import AlwaysFails
from tests.support.jobs import CountedTask, RecordTask


class ClaimTest(RedisTestCase):
    def claim(self, identity="nodeA", processor=0):
        return Claim(self.config, identity=identity, processor_id=processor)

    def test_claim_ack(self):
        job_id = RecordTask.enqueue(1)
        record = self.claim().next()
        self.assertEqual(record.envelope["id"], job_id)
        self.assertTrue(record.complete())
        self.assertFalse(record.complete())
        self.assertIsNone(self.claim().next())

    def test_requeue_then_stale_ack_is_fenced(self):
        RecordTask.enqueue(1)
        first = self.claim().next()
        self.assertTrue(first.requeue())
        second = self.claim("nodeB").next()
        self.assertFalse(first.complete())
        self.assertTrue(second.complete())

    def test_dead_node_claims_are_recovered(self):
        job_id = RecordTask.enqueue(1)
        self.assertIsNotNone(self.claim("ghost:1:abc").next())
        self.assertEqual(recover(self.config, dead_identities=("ghost:1:abc",)), 1)
        record = self.claim("nodeB").next()
        self.assertEqual(record.envelope["id"], job_id)
        report = IntegrityCheck.call(expected_job_ids=[job_id])
        self.assertTrue(report.ok(), report)

    def test_a_restarted_processor_takes_the_claim_that_it_left_behind(self):
        RecordTask.enqueue(1)
        before, again = self.claim().next(), self.claim().next()
        self.assertEqual((again.envelope["id"], again.claim_token), (before.envelope["id"], before.claim_token))

    def test_a_deferred_ack_is_sent_with_the_next_reservation(self):
        RecordTask.enqueue(1)
        RecordTask.enqueue(2)
        claim, results = self.claim(), []
        first = claim.next()
        claim.defer_ack(first, results.append)
        self.assertEqual(results, [])
        second = claim.next()
        self.assertEqual(results, [True])
        self.assertNotEqual(second.envelope["id"], first.envelope["id"])
        claim.defer_ack(second, results.append)
        self.assertIsNone(claim.next())
        self.assertEqual((results, self.redis.call("KEYS", f"{keyspace.PREFIX}:node:*")), ([True, True], []))

    def test_live_nodes_are_not_recovered(self):
        RecordTask.enqueue(1)
        identity = f"{socket.gethostname()}:{os.getpid()}:abc"
        self.claim(identity).next()
        self.redis.call("HSET", keyspace.node(identity), "beat", time.time())
        self.assertEqual(recover(self.config), 0)


class FailureTest(RedisTestCase):
    def test_final_failure_archives_and_calls_hook(self):
        from solid_jobs import Conductor
        job_id = AlwaysFails.enqueue(1)
        self.config.requires = ["tests.support.crashy"]
        conductor = Conductor(self.config, stop_grace=3.0).start()
        self.addCleanup(conductor.stop)
        deadline = time.time() + 30
        while time.time() < deadline and not self.redis.call("SCARD", "test:final"):
            time.sleep(0.1)
        self.assertEqual(self.redis.call("SMEMBERS", "test:final"), [job_id])
        conductor.stop()
        report = IntegrityCheck.call(expected_job_ids=[job_id])
        self.assertTrue(report.ok(), report)


class Unreadable(Exception):
    def __str__(self):
        raise RuntimeError("no message")


class BadCallbacks(Task, channel="default", max_failures=1):
    @classmethod
    def retry_delay(cls, failure_count, error, envelope):
        if "delay" in envelope["arguments"]:
            return float("nan")
        raise RuntimeError("callback")

    @classmethod
    def after_final_failure(cls, envelope, error):
        raise SystemExit(1)

    def execute_task(self, *_what):
        raise Unreadable


class CallbackTest(IsolatedTestCase):
    def test_callbacks_that_fail_and_a_message_that_cannot_be_read_end_neither_the_engine_nor_the_job(self):
        self.redis_config()
        self.config.retry_base_delay = 0
        BadCallbacks.enqueue("raises")
        BadCallbacks.enqueue("delay")
        CountedTask.enqueue("next")

        def done():
            Timer(self.config).enqueue_due()
            return self.redis.call("ZCARD", keyspace.DISCARDED) == 2 and self.redis.call("GET", "test:runs:next") == "1"

        run_engine(self.config, done)
        for raw in self.redis.call("ZRANGE", keyspace.DISCARDED, 0, -1):
            job = json.loads(raw)
            self.assertEqual((job["failure_count"], job["exception_type"]), (2, "Unreadable"))
        self.assertTrue(any("retry_delay of" in line for line in self.lines), self.lines)

    def test_a_text_that_was_cut_in_the_middle_of_an_emoji_cannot_make_a_job_that_no_worker_can_take(self):
        self.redis_config()
        cut = "done \ud83d"
        for publish in (lambda: RecordTask.enqueue(cut), lambda: RecordTask.enqueue({cut: 1}),
                        lambda: RecordTask.enqueue_after(60, cut)):
            with self.assertRaisesRegex(InvalidArgumentError, "not valid Unicode"):
                publish()
        self.config.on_complex_arguments = "ignore"
        with self.assertRaisesRegex(InvalidArgumentError, "not valid Unicode"):
            RecordTask.enqueue(cut)
        RecordTask.enqueue("\\ud83d and \U0001f600")  # a backslash, and a whole emoji
        claim = Claim(self.config, identity="host:1:c", processor_id=0)
        record = claim.next()
        self.assertEqual(record.envelope["arguments"], ["\\ud83d and \U0001f600"])
        FailurePolicy.call(config=self.config, payload=record.envelope, error=RuntimeError(cut))
        [stored] = self.redis.call("ZRANGE", keyspace.RETRIES, 0, -1)
        self.assertEqual(json.loads(stored)["exception_message"], "done ?")
        record.complete()
        self.redis.call("ZADD", keyspace.RETRIES, 1, stored)
        Timer(self.config).enqueue_due()
        self.assertEqual(claim.next().envelope["failure_count"], 1)

    def test_arguments_that_no_worker_could_read_are_refused_and_the_deepest_readable_ones_are_taken(self):
        self.redis_config()
        self.config.on_complex_arguments = "ignore"
        self.addCleanup(sys.setrecursionlimit, sys.getrecursionlimit())
        sys.setrecursionlimit(20_000)

        def nested(depth):
            value = 1
            for level in range(depth):
                value = {"value": value} if level % 2 else [value]
            return value

        with self.assertRaisesRegex(InvalidArgumentError, "nested too deeply"):
            RecordTask.enqueue(nested(999))
        RecordTask.enqueue(nested(998))
        self.assertIsNotNone(Claim(self.config, identity="host:1:c", processor_id=0).next())

    def test_weighted_channels_are_visited_proportionally_and_paused_ones_are_skipped(self):
        self.redis_config(channels=[("a", 3), ("b", 1)])
        claim = Claim(self.config, identity="host:1:c", processor_id=0)
        seen = [claim._next_channel(claim.channels) for _ in range(8)]
        self.assertEqual(seen.count(keyspace.channel("a")), 6)
        Channel("a", self.config).pause()
        claim._refresh_paused()
        self.assertEqual(set(claim.available_channels), {keyspace.channel("b")})


class DropInterceptor:
    def around(self, context, proceed):
        return None


class TagInterceptor:
    def around(self, context, proceed):
        return proceed()


class InterceptorTest(RedisTestCase):
    def tearDown(self):
        self.config.publish_interceptors.discard(DropInterceptor)
        self.config.publish_interceptors.discard(TagInterceptor)

    def test_publish_interceptor_can_drop(self):
        self.config.publish_interceptors.use(DropInterceptor)
        self.assertIsNone(RecordTask.enqueue(1))
        self.assertEqual(self.redis.call("LLEN", "solid_jobs:channel:default"), 0)

    def test_passthrough_interceptor(self):
        self.config.publish_interceptors.use(TagInterceptor)
        self.assertIsNotNone(RecordTask.enqueue(1))


if __name__ == "__main__":
    unittest.main()
