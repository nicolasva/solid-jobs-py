"""The scheduler moves the due jobs of all three languages, and keeps what it cannot move."""
import json
import sys
import time
import unittest

import solid_jobs
from solid_jobs import Blueprint, IntegrityCheck, PlannedTasks, Publisher, keyspace, recovery
from solid_jobs.catalog import Channel, Counters
from solid_jobs.claim import Claim
from solid_jobs.timer import Timer
from tests.helpers import IsolatedTestCase
from tests.support.liveness import beat_interval, write_lasting_beat

RECORD = "tests.support.jobs.RecordTask"


def envelope(id, **extra):
    return json.dumps({"id": id, "task": RECORD, "arguments": [1], "channel": "default", **extra})


class CountingInterceptor:
    calls = 0

    def around(self, context, proceed):
        CountingInterceptor.calls += 1
        return proceed()


class RefusingInterceptor:
    def around(self, context, proceed):
        raise RuntimeError("refused")


class DroppingInterceptor:
    def around(self, context, proceed):
        return None


class SchedulerTest(IsolatedTestCase):
    def setUp(self):
        self.redis_config()

    def ready(self, channel="default"):
        return self.redis.call("LRANGE", keyspace.channel(channel), 0, -1)

    def plan(self, raw, score=1, key=keyspace.PLANNED):
        self.redis.call("ZADD", key, score, raw)

    def planned(self):
        return self.redis.call("ZCARD", keyspace.PLANNED)

    def test_a_promoted_job_keeps_its_big_numbers(self):
        self.plan('{"id":"n","task":"X","channel":"default","arguments":[12345678901234567890, 9007199254740993]}')
        self.assertEqual(Timer(self.config).enqueue_due(), 1)
        self.assertIn('"arguments":[12345678901234567890,9007199254740993]', self.ready()[0])
        [job] = Channel("default", self.config)
        self.assertEqual(job.envelope["max_failures"], 25)
        job.requeue()
        self.assertEqual(len(self.ready()), 1)
        self.assertIn("12345678901234567890", self.ready()[0])

    def test_publish_interceptors_do_not_run_again_for_a_job_that_becomes_due(self):
        CountingInterceptor.calls = 0
        self.config.publish_interceptors.use(CountingInterceptor)
        Publisher(self.config).publish({"task": RECORD, "arguments": [1], "run_at": time.time() - 1})
        self.assertEqual(Timer(self.config).enqueue_due(), 1)
        self.assertEqual((CountingInterceptor.calls, len(self.ready())), (1, 1))

    def test_a_member_that_is_not_a_job_goes_to_the_quarantine_byte_for_byte_and_the_others_are_promoted(self):
        malformed = {
            '{"id":"cut","task":"Rec': "invalid_json",
            "[" * 100_000: "invalid_json",
            "[1,2]": "not_an_object",
            '{"id":"t","arguments":[]}': "invalid_task",
            '{"id":"a","task":"Record","arguments":{}}': "invalid_arguments",
            '{"id":"h","task":"Record","arguments":["half of an emoji \\ud83d"]}': "unencodable",
            '{"id":"d","task":"Record","arguments":%s}' % ("[" * 1000 + "]" * 1000): "invalid_envelope",
        }
        binary = b'{"id":"b","task":"Record","arguments":["\xff\xfe"],"channel":"default"}'
        self.addCleanup(sys.setrecursionlimit, sys.getrecursionlimit())
        sys.setrecursionlimit(20_000)  # with the limit of Python itself, the last one is "invalid_json"
        for raw in [*malformed, binary]:
            self.plan(raw)
        self.plan(envelope("good"), 2)
        self.assertEqual(Timer(self.config).enqueue_due(), 1)
        self.assertEqual(self.planned(), 0)

        tasks = list(solid_jobs.QuarantinedTasks(self.config))
        self.assertEqual({task.raw: task.reason for task in tasks}, {**malformed, binary: "unencodable"})
        self.assertEqual({task.source for task in tasks}, {keyspace.PLANNED})
        self.assertEqual(Counters(self.config).quarantined(), 8)
        self.assertEqual(self.observer.names().count("quarantined"), 8)
        self.assertEqual(len([line for line in self.lines if "quarantine" in line]), 1, "one message per minute")

        report = IntegrityCheck.call(expected_job_ids=["good", "t", "a", "b", "h"], config=self.config)
        self.assertEqual((report.lost, len(report.quarantined), report.ok()), ([], 8, False))

        entry = next(task for task in tasks if task.job_id == "a")
        entry.requeue({"task": RECORD, "arguments": [], "id": "a"})
        self.assertIsNone(solid_jobs.QuarantinedTasks(self.config).find(entry.id))
        self.assertEqual(len(self.ready()), 2)

    def test_a_job_whose_channel_has_left_this_redis_is_held_reported_and_released_by_hand(self):
        self.plan(envelope("stays", channel="moved"), key=keyspace.RETRIES)
        self.plan(envelope("goes"))
        self.config.channel_backends = {"moved": "solid_engine"}
        timer = Timer(self.config)
        self.assertEqual((timer.enqueue_due(), timer.enqueue_due()), (1, 0))
        self.assertEqual((self.redis.call("ZCARD", keyspace.RETRIES), len(self.ready())), (1, 1))
        blocked = [payload for name, payload in self.observer.events if name == "job.promotion_blocked"]
        self.assertEqual([(each["job_id"], each["backend"], each["due_at"]) for each in blocked],
                         [("stays", "solid_engine", 1)])

        [held] = solid_jobs.HeldTasks(self.config)
        self.assertEqual((held.id, held.channel, held.backend, held.source, held.due_at.timestamp()),
                         ("stays", "moved", "solid_engine", keyspace.RETRIES, 1))
        self.assertEqual(Counters(self.config).held(), 1)

        self.config.channel_backends = {}
        self.assertEqual((Counters(self.config).held(), timer.enqueue_due(), len(self.ready("moved"))), (0, 1, 1))

    def test_more_held_jobs_than_one_tick_reads_do_not_stop_the_others(self):
        self.config.channel_backends = {"moved": "solid_engine"}
        with self.redis.pipelined() as pipeline:
            for index in range(1500):
                pipeline.call("ZADD", keyspace.PLANNED, 1, envelope(f"held-{index}", channel="moved"))
            pipeline.call("ZADD", keyspace.PLANNED, 2, envelope("behind"))
        timer = Timer(self.config)
        self.assertEqual((timer.enqueue_due(), timer.enqueue_due(), self.planned()), (0, 1, 1500))

    def test_a_redis_that_refuses_one_channel_does_not_stop_the_others_and_the_job_stays(self):
        self.redis.call("SET", keyspace.channel("broken"), "not a list")
        self.plan(envelope("blocked", channel="broken"))
        self.plan(envelope("good"), 2)
        timer = Timer(self.config)
        self.assertEqual((timer.enqueue_due(), self.planned()), (1, 1))
        self.redis.call("DEL", keyspace.channel("broken"))
        self.assertEqual((timer.enqueue_due(), len(self.ready("broken"))), (1, 1))

    def test_an_error_in_recovery_does_not_stop_the_promotion(self):
        self.redis.call("SET", keyspace.claimed("gone:1:x", 0), "not a list")
        self.plan(envelope("due"))
        local = Blueprint.from_snapshot(self.config.snapshot())
        local.poll_interval_average = 0.05
        write_lasting_beat(self.redis, local.identity)
        end = time.monotonic() + 1
        with beat_interval(0):
            Timer(local).run(lambda: time.monotonic() > end)
        self.assertEqual(len(self.ready()), 1)
        self.assertEqual(len([line for line in self.lines if "could not give back the jobs of" in line]), 1)

    def test_a_job_whose_publisher_has_gone_does_not_stop_the_jobs_behind_it(self):
        self.redis.call("SET", f"{keyspace.PUBLICATION_PREFIX}p1", "owner", "PX", 30_000)
        self.redis.call("LPUSH", keyspace.channel("default"), envelope("unfinished", _solid_jobs_publication="p1"))
        self.redis.call("LPUSH", keyspace.channel("default"), envelope("next"))
        record = Claim(self.config, identity="host:1:c", processor_id=0).next()
        self.assertEqual((record and record.envelope["id"], len(self.ready())), ("next", 1), "it keeps its place")
        self.assertTrue(record.complete())

    def test_recovery_gives_a_job_back_byte_for_byte(self):
        raw = '{"id":"r","task":"Record","channel":"default","arguments":[],"n":1.0,"big":12345678901234567890}'
        self.redis.call("LPUSH", keyspace.claimed("gone:1:x", 0), raw)
        self.assertEqual((recovery.call(self.config), self.ready()), (1, [raw]))

    def test_recovery_leaves_the_node_that_the_caller_knows_to_be_alive(self):
        self.redis.call("LPUSH", keyspace.claimed(self.config.identity, 0), envelope("mine"))
        self.assertEqual(recovery.call(self.config, spare=self.config.identity), 0)
        self.assertEqual(recovery.call(self.config, dead_identities=[self.config.identity]), 1)

    def test_requeue_publishes_the_job_before_it_removes_it(self):
        Publisher(self.config).publish({"task": RECORD, "arguments": [1], "id": "j", "run_at": time.time() + 60})
        [job] = PlannedTasks(self.config)
        self.config.publish_interceptors.use(RefusingInterceptor)
        with self.assertRaisesRegex(RuntimeError, "refused"):
            job.requeue()
        self.assertEqual(self.planned(), 1, "a failure keeps the job")
        self.config.publish_interceptors.discard(RefusingInterceptor)
        self.config.publish_interceptors.use(DroppingInterceptor)
        self.assertIsNone(job.requeue())
        self.assertEqual(self.planned(), 1, "a dropped publication keeps the job")
        self.config.publish_interceptors.discard(DroppingInterceptor)
        self.assertEqual((job.requeue(), self.planned()), ("j", 0))


if __name__ == "__main__":
    unittest.main()
