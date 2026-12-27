"""What a broken connection to Redis, or an error that Redis answers, does to a job: it is neither lost nor run twice, and
no worker ends."""
import json
import os
import time
import unittest

from solid_jobs import Blueprint, Conductor, RedisConnectionError, gateway, keyspace, settings
from solid_jobs.catalog import Channel
from solid_jobs.claim import RESERVE
from solid_jobs.timer import Timer
from tests.helpers import REDIS_URL, IsolatedTestCase, run_engine, wait_for
from tests.support.jobs import ChangesItsArguments, CountedTask, RecordTask
from tests.support.lossy_redis import LossyRedis

CLAIMED = keyspace.claimed("host:1:engine", 0)


class LostRepliesTest(IsolatedTestCase):
    """``self.redis`` reaches Redis without the relay."""

    def setUp(self):
        os.environ["REDIS_URL"] = REDIS_URL
        self.relay = LossyRedis(REDIS_URL)
        self.addCleanup(self.relay.close)
        self.direct = Blueprint(redis_url=REDIS_URL, concurrency=1)
        self.addCleanup(self.direct.close)
        self.redis = self.direct.redis_pool
        self.redis.call("FLUSHDB")
        self.redis.call("SCRIPT", "FLUSH")  # the relay recognises a script by its text, which is sent the first time
        self.configure(redis_url=self.relay.url)
        self.config.requires = ["tests.support.jobs"]
        self.addCleanup(setattr, CountedTask, "while_running", None)

    def runs(self, key):
        return int(self.redis.call("GET", f"test:runs:{key}") or 0)

    def claimed(self):
        return self.redis.call("EXISTS", CLAIMED) == 1

    def test_a_publication_whose_reply_is_lost_says_that_its_outcome_is_unknown_and_stores_the_job_once(self):
        self.relay.lose_reply("LPUSH")
        with self.assertRaises(RedisConnectionError) as raised:
            RecordTask.enqueue(1)
        self.assertTrue(raised.exception.outcome_unknown)
        self.assertEqual(self.redis.call("LLEN", keyspace.channel("default")), 1)

    def test_a_publication_that_never_arrives_is_reported_and_can_be_repeated(self):
        self.relay.lose_request("ZADD")
        with self.assertRaises(RedisConnectionError):
            RecordTask.enqueue_after(60, 1)
        RecordTask.enqueue_after(60, 1)
        self.assertEqual(self.redis.call("ZCARD", keyspace.PLANNED), 1)

    def test_a_job_whose_reservation_got_no_reply_runs_once(self):
        CountedTask.enqueue("a")
        lost = self.relay.lose_reply("claim_token = ARGV[1]")
        run_engine(self.config, lambda: self.redis.call("LLEN", keyspace.channel("default")) == 0 and self.runs("a") == 1)
        self.assertEqual((lost.hits, self.runs("a"), self.claimed()), (1, 1, False))

    def test_a_reservation_that_redis_runs_late_leaves_no_job_behind(self):
        """The worker has asked again meanwhile."""
        keys = [f"late-{index}" for index in range(10)]
        for key in keys:
            CountedTask.enqueue(key)
        late = self.relay.delay("claim_token = ARGV[1]", 0.6)
        CountedTask.while_running = lambda _key: time.sleep(0.15)
        total = lambda: sum(self.runs(key) for key in keys)
        run_engine(self.config, lambda: late.arrived and total() >= 10 and not self.claimed())
        self.assertEqual((total(), self.redis.call("LLEN", keyspace.channel("default"))), (10, 0))
        self.assertEqual([line for line in self.lines if "stale" in line], [])

    def cut_acknowledgement(self, lose):
        CountedTask.enqueue("a")
        CountedTask.enqueue("b")
        cut = []

        def while_running(_key):  # the acknowledgement of `a` comes next
            if not cut:
                cut.append(getattr(self.relay, lose)("EVALSHA", 3))

        CountedTask.while_running = while_running
        run_engine(self.config, lambda: self.runs("b") >= 1)
        self.assertEqual((self.runs("a"), self.runs("b"), cut[0].hits, self.claimed()), (1, 1, 3, False))

    def test_a_finished_job_does_not_run_again_after_an_acknowledgement_that_never_arrives(self):
        self.cut_acknowledgement("lose_request")

    def test_a_finished_job_does_not_run_again_after_an_acknowledgement_whose_reply_is_lost(self):
        self.cut_acknowledgement("lose_reply")

    def test_a_finished_job_does_not_run_again_when_redis_has_forgotten_a_part_of_the_scripts(self):
        for key in ("before", "a", "b"):
            CountedTask.enqueue(key)
        restarted = []

        def while_running(key):
            if key == "a" and not restarted:
                restarted.append(True)
                self.redis.call("SCRIPT", "FLUSH")
                self.redis.call("SCRIPT", "LOAD", RESERVE)  # by another worker, which had no job

        CountedTask.while_running = while_running
        run_engine(self.config, lambda: self.runs("b") >= 1)
        self.assertEqual((self.runs("a"), self.runs("b"), self.claimed()), (1, 1, False))

    def test_an_acknowledgement_that_redis_refuses_for_a_while_is_repeated_and_its_job_does_not_run_again(self):
        CountedTask.enqueue("a")
        refusals = []

        def done():
            if self.runs("a") == 1 and not refusals:
                refusals.append(self.relay.refuse("EVAL", "LOADING Redis is loading", 6))
            return refusals and refusals[0].hits == 6 and not self.claimed()

        run_engine(self.config, done)
        self.assertEqual(self.runs("a"), 1)

    def test_a_retry_whose_reply_is_lost_is_stored_once_and_the_job_does_not_run_again_meanwhile(self):
        CountedTask.enqueue("x", "fail")
        lost = self.relay.lose_reply("ZADD", 2)
        run_engine(self.config, lambda: self.redis.call("ZCARD", keyspace.RETRIES) and not self.claimed())
        self.assertEqual((lost.hits, self.runs("x"), self.redis.call("ZCARD", keyspace.RETRIES)), (2, 1, 1))

    def test_a_discarded_job_whose_reply_is_lost_is_stored_once(self):
        CountedTask.with_options(max_failures=0).enqueue("x", "fail")
        self.relay.lose_reply("ZREMRANGEBYRANK", 2)
        run_engine(self.config, lambda: self.redis.call("ZCARD", keyspace.DISCARDED) and not self.claimed())
        self.assertEqual((self.runs("x"), self.redis.call("ZCARD", keyspace.DISCARDED)), (1, 1))

    def refused_by_redis(self, answer):
        CountedTask.enqueue("a")
        CountedTask.enqueue("x", "fail")
        self.relay.refuse("EVALSHA", answer, 3)
        self.relay.refuse("ZADD", answer, 2)
        run_engine(self.config, lambda: self.runs("a") == 1 and self.redis.call("ZCARD", keyspace.RETRIES) == 1)
        self.assertEqual((self.runs("a"), self.runs("x")), (1, 1))

    def test_loading_ends_no_engine_and_each_job_runs_once(self):
        self.refused_by_redis("LOADING Redis is loading the dataset in memory")

    def test_readonly_ends_no_engine_and_each_job_runs_once(self):
        self.refused_by_redis("READONLY You can't write against a read only replica.")

    def test_noperm_ends_no_engine_and_each_job_runs_once(self):
        self.refused_by_redis("NOPERM this user has no permissions")

    def test_oom_ends_no_engine_and_each_job_runs_once(self):
        self.refused_by_redis("OOM command not allowed")

    def test_a_planned_job_survives_a_promotion_whose_request_or_reply_is_lost(self):
        for index, lose in enumerate(("lose_request", "lose_reply")):
            self.redis.call("FLUSHDB")
            self.observer.events.clear()
            job = {"id": f"p{index}", "task": "tests.support.jobs.RecordTask", "arguments": [1], "channel": "default"}
            self.redis.call("ZADD", keyspace.PLANNED, 1, json.dumps(job))
            rule = getattr(self.relay, lose)(f"p{index}", 2)
            timer = Timer(self.config)
            with self.assertRaises(RedisConnectionError):
                timer.enqueue_due()
            timer.enqueue_due()
            self.assertEqual([task.id for task in Channel("default", self.direct)], [f"p{index}"], lose)
            self.assertEqual(self.redis.call("ZCARD", keyspace.PLANNED), 0)
            self.assertEqual(self.observer.names(), ["enqueued", "journaled"], lose)
            self.assertEqual(self.redis.call("KEYS", f"{keyspace.PUBLICATION_PREFIX}*"), [])
            self.assertEqual(rule.hits, 2)

    def test_a_server_lives_through_an_outage_of_redis(self):
        server = Conductor(self.config, stop_grace=3.0).start()
        self.addCleanup(server.stop)
        target, self.relay.target = self.relay.target, ("127.0.0.1", 1)  # nobody listens there
        self.relay.cut()
        time.sleep(1.5)
        self.assertIsNone(server.next_control_signal())
        self.relay.target = target
        job = {"id": "after", "task": "tests.support.jobs.CountedTask", "arguments": ["after"], "channel": "default"}
        self.redis.call("ZADD", keyspace.PLANNED, 1, json.dumps(job))
        wait_for(lambda: self.runs("after") == 1)
        self.assertEqual([result["status"] for result in server.stop()], ["stopped"])

    def test_a_job_that_calls_exit_is_a_failed_job_and_does_not_end_its_engine(self):
        CountedTask.enqueue("a", "exit")
        CountedTask.enqueue("b")
        run_engine(self.config, lambda: self.runs("b") == 1)
        self.assertEqual((self.runs("a"), self.redis.call("ZCARD", keyspace.RETRIES)), (1, 1))

    def test_a_failed_job_that_has_changed_its_arguments_is_tried_again_with_the_published_ones(self):
        ChangesItsArguments.enqueue([1])
        CountedTask.enqueue("b")
        run_engine(self.config, lambda: self.runs("b") == 1)
        [raw] = self.redis.call("ZRANGE", keyspace.RETRIES, 0, -1)
        self.assertEqual(json.loads(raw)["arguments"], [[1]])


def tearDownModule():
    settings.reset()
    gateway.shutdown()


if __name__ == "__main__":
    unittest.main()
