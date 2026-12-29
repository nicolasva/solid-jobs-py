"""A job that ends its server each time comes back ``max_crashes`` times, and the jobs that ran next to it never pay for it. The
rules are in the scripts, which are those of the Ruby version, and crash_limit_test.rb checks them there. Here is what Python
does with them."""
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import unittest

from solid_jobs import Blueprint, Conductor, DiscardedTasks, gateway, keyspace, recovery, settings
from solid_jobs.backends import Redis
from solid_jobs.claim import Claim
from solid_jobs.engine import Engine
from tests.helpers import REDIS_URL, IsolatedTestCase, Observer, run_engine, wait_for
from tests.support.deadly import Deadly, Long
from tests.support.jobs import EndsItsWorker, MarkedTask
from tests.support.liveness import beat_interval, write_beat
from tests.support.lossy_redis import LossyRedis
from tests.support.solid_engine import SolidEngineServer, needs_engine

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
CHANNEL = keyspace.channel("default")


class Application(Observer):
    """The instrumenter of an application. Each part of the server has its own one."""

    received = []

    def __init__(self):
        self.events = self.received


class CrashLimitTest(IsolatedTestCase):
    def setUp(self):
        self.redis_config()
        self.config.requires = ["tests.support.jobs"]
        self.config.poll_interval_average = 0.1
        directory = tempfile.mkdtemp(prefix="sj-crashes-")
        self.addCleanup(shutil.rmtree, directory)
        self.file = os.path.join(directory, "marks")
        open(self.file, "w").close()
        self.servers = 0

    def marks(self):
        with open(self.file) as file:
            return file.read().split()

    def events(self, name):
        return [payload for event, payload in self.observer.events if event == name]

    def logged(self, pattern):
        return len([line for line in self.lines if re.search(pattern, line)])

    def ready(self):
        return [json.loads(raw)["id"] for raw in self.redis.call("LRANGE", CHANNEL, 0, -1)]

    def abandoned(self):
        jobs = map(json.loads, self.redis.call("ZRANGE", keyspace.DISCARDED, 0, -1))
        return [(job["id"], job["crash_count"]) for job in jobs]

    def crashes(self, id):
        return self.redis.call("HVALS", keyspace.crashes(id))

    def held(self, identity):
        return [json.loads(raw) for raw in self.redis.call("HVALS", keyspace.claims(identity))]

    def push(self, *ids):
        for id in ids:
            self.redis.call("LPUSH", CHANNEL, json.dumps({
                "id": id, "task": "tests.support.jobs.MarkedTask", "channel": "default", "arguments": [self.file, id]}))

    def server_with(self, jobs, config=None):
        """A server without a beat, on another host: Recovery takes it for dead. Its workers have taken the first jobs."""
        self.servers += 1
        identity = f"elsewhere:1:server{self.servers}"
        claims = [Claim(config or self.config, identity=identity, processor_id=worker).next() for worker in range(jobs)]
        return [claim for claim in claims if claim]

    def crash(self, jobs=1):
        ids = [claim.id for claim in self.server_with(jobs)]
        recovery.call(self.config)
        return ids

    def other(self, redis_url):
        config = Blueprint(redis_url=redis_url, concurrency=1)
        config.instrumenter = self.observer
        self.addCleanup(config.close)
        return config

    def serve(self):
        server = Conductor(self.config, stop_grace=5.0).start()
        self.addCleanup(server.stop)
        return server

    def test_a_job_that_ends_its_server_each_time_is_abandoned_after_three_returns_with_its_data(self):
        fields = '"id":"poison","task":"Marked","channel":"default","arguments":[1.0,12345678901234567890,[],{}]'
        self.redis.call("LPUSH", CHANNEL, "{%s}" % fields)
        for _ in range(3):
            self.assertEqual(self.crash(), ["poison"])
            self.assertEqual(self.redis.call("LRANGE", CHANNEL, 0, -1), ["{%s}" % fields])
        [last] = self.server_with(1)
        before = time.time()
        self.assertEqual(recovery.call(self.config), 0)

        self.assertEqual(self.ready(), [])
        [raw] = self.redis.call("ZRANGE", keyspace.DISCARDED, 0, -1)
        now = json.loads(raw)["last_failed_ms"]
        self.assertGreaterEqual(now, int(before * 1000))
        reason = "its server has ended 4 times while it was running"
        self.assertEqual(raw, "{%s,%s}" % (fields, (
            f'"first_failed_ms":{now},"failure_count":0,"exception_type":"SolidJobs::TooManyCrashes",'
            f'"exception_message":"{reason}","last_failed_ms":{now},"crash_count":4')))
        self.assertEqual([key for key in self.redis.call("KEYS", "solid_jobs:*") if not key.startswith(keyspace.PUBLICATION_PREFIX)],
                         [keyspace.DISCARDED])

        where = {"job_id": "poison", "queue": "default", "job_class": "Marked", "node_id": "elsewhere:1:server4",
                 "reservation_id": last.claim_token, "attempt": 4, "worker_id": 0, "interpreter_id": 0}
        self.assertEqual([(event["crashes"], event["abandoned"]) for event in self.events("job.crashed")],
                         [(1, False), (2, False), (3, False), (4, True)])
        self.assertEqual(self.events("job.crashed")[-1],
                         {**where, "crashes": 4, "max_crashes": 3, "jobs_in_progress": 1, "abandoned": True})
        self.assertEqual(self.events("job.dead"),
                         [{**where, "error_class": "SolidJobs::TooManyCrashes", "error_message": reason}])
        self.assertEqual(len(self.events("job.recovered")), 3)
        self.assertEqual(self.logged(r"^ERROR SolidJobs has abandoned job poison \(Marked\): its server has ended 4 times"), 1)

        # Published again, it has all its attempts again.
        DiscardedTasks(self.config).requeue_all()
        self.assertEqual([self.crash(), self.crash(), self.crash(), self.ready()], [["poison"]] * 4)

    def test_the_discarded_tasks_keep_their_limits_and_a_crash_counts_for_three_days(self):
        def add(id, age):
            self.redis.call("ZADD", keyspace.DISCARDED, time.time() - age, json.dumps({"id": id}))

        self.push("job")
        self.crash()
        left = self.redis.call("PTTL", keyspace.crashes("job")) / 3_600_000
        self.assertTrue(71 < left <= 72, left)

        self.redis.call("FLUSHDB")
        self.config.max_crashes, self.config.discarded_retention = 0, 60
        self.push("first", "second")
        add("old", 61)
        add("recent", 30)
        self.crash()
        self.assertEqual([job["id"] for job in map(json.loads, self.redis.call("ZRANGE", keyspace.DISCARDED, 0, -1))], ["recent", "first"])
        self.config.discarded_limit = 1
        self.crash()
        self.assertEqual(self.abandoned(), [("second", 1)])

    def test_the_number_of_returns_is_a_setting(self):
        for limit, returns in ((0, 0), (1, 1), (None, 6)):
            with self.subTest(max_crashes=limit):
                self.redis.call("FLUSHDB")
                self.config.max_crashes = limit
                self.push("poison")
                for _ in range(returns):
                    self.crash()
                self.assertEqual(self.ready(), ["poison"])
                self.crash()
                self.assertEqual(self.abandoned(), [] if limit is None else [("poison", limit + 1)])
        for value in (-1, 1.5, "3", True):
            with self.assertRaises(ValueError):
                self.config.max_crashes = value
        self.assertEqual(Blueprint().max_crashes, 3)
        self.assertIsNone(Blueprint.from_snapshot(self.config.snapshot()).max_crashes)

    def test_a_recovery_whose_reply_is_lost_counts_the_crash_once(self):
        relay = LossyRedis(REDIS_URL)
        self.addCleanup(relay.close)
        distant = self.other(relay.url)
        self.push("poison")
        for count in range(1, 5):
            self.server_with(1)
            lost = relay.lose_reply("ended_with")
            recovery.call(distant)
            self.assertEqual(lost.hits, 1)
            if count < 4:
                self.assertEqual((len(self.crashes("poison")), self.ready()), (count, ["poison"]))
        self.assertEqual((self.abandoned(), self.ready()), ([("poison", 4)], []))
        self.assertEqual([event["crashes"] for event in self.events("job.crashed")], [1, 2, 3, 4])

    def test_jobs_that_were_running_together_are_not_abandoned_they_run_alone(self):
        self.push("a", "b", "c")
        for _ in range(3):
            self.assertEqual(len(self.crash(3)), 3)
        self.assertEqual((sorted(self.ready()), self.abandoned()), (["a", "b", "c"], []))

        workers = [Claim(self.config, identity="elsewhere:1:next", processor_id=worker) for worker in range(2)]
        first = workers[0].next()
        self.assertEqual(self.logged(rf"^WARNING SolidJobs lets job {first.id} \(tests\.support\.jobs\.MarkedTask\) run alone"), 1)
        self.assertIsNone(workers[1].next())
        # The acknowledgement leaves with the next reservation.
        acknowledged = []
        workers[0].defer_ack(first, acknowledged.append)
        second = workers[0].next()
        self.assertEqual((acknowledged, workers[1].next(), second.requeue()), ([True], None, True))
        self.assertEqual(workers[1].next().id, second.id)

    def test_a_job_that_waits_to_run_alone_lets_the_others_end(self):
        self.push("a", "b")
        for _ in range(3):
            self.crash(2)
        self.push("fresh")
        self.redis.call("LMOVE", CHANNEL, CHANNEL, "LEFT", "RIGHT")  # it is the next one
        workers = [Claim(self.config, identity="elsewhere:1:next", processor_id=worker) for worker in range(2)]
        fresh = workers[0].next()
        self.assertEqual((fresh.id, workers[1].next(), workers[1].next()), ("fresh", None, None))
        self.assertEqual(self.logged("run alone"), 1)
        self.assertTrue(fresh.complete())
        self.assertIn(workers[1].next().id, ("a", "b"))
        self.assertIsNone(workers[0].next())

    def test_a_server_that_also_works_for_solid_engine_needs_seven_crashes_more(self):
        self.config.backends = {"engine": {"adapter": "solid_engine", "url": "unix:///nowhere"}}
        self.config.channel_backends = {"fast": "engine"}
        self.config.channels = ["default", "fast"]
        local = Blueprint.from_snapshot(self.config.snapshot())
        self.addCleanup(local.close)
        self.assertTrue(local.mixed)
        self.push("ends", "next")
        worker = Claim(local, identity="elsewhere:1:both", processor_id=0)
        worker.defer_ack(worker.next(), self.assertTrue)
        self.assertEqual((worker.next().id, [claim["doubt"] for claim in self.held("elsewhere:1:both")]), ("next", [7]))
        self.redis.call("FLUSHDB")
        self.push("poison")
        for _ in range(11):
            self.assertEqual(self.abandoned(), [])
            self.server_with(1, local)
            recovery.call(self.config)
        self.assertEqual(self.abandoned(), [("poison", 11)])

    def test_a_server_that_was_cut_off_from_redis_withdraws_the_crash_that_has_not_happened(self):
        MarkedTask.enqueue(self.file, "slow", "wait", 0.4)
        [id] = self.ready()

        def done():
            if not self.marks():
                return False
            if not self.events("job.crashed"):
                recovery.call(self.config)
                self.assertEqual(len(self.crashes(id)), 1)
            return self.logged("rejected stale completion") == 1 and not self.crashes(id)

        run_engine(self.config, done)

    def test_a_server_that_stops_after_it_was_cut_off_withdraws_the_crash_too_if_redis_lets_it(self):
        relay = LossyRedis(REDIS_URL)
        self.addCleanup(relay.close)
        relay.refuse("HDEL", "ERR not now")
        engine = Engine(self.other(relay.url), identity="host:1:cut", processor_id=0)
        self.push("job")
        for counted in (["1"], []):
            claim = engine._retrieve()
            recovery.call(self.config)
            engine._requeue(claim)
            self.assertEqual((self.ready(), self.crashes("job")), (["job"], counted))
            self.redis.call("DEL", keyspace.crashes("job"))
        self.assertEqual(self.logged("rejected stale requeue"), 2)

        relay.refuse("HDEL", "ERR not now")
        engine._acknowledged(engine._retrieve(), False)  # an error of Redis must not reach the reservation that comes with it

    def test_the_jobs_of_a_program_that_takes_them_itself_are_not_counted(self):
        """It has no beat: it looks dead while it works."""
        self.push("job")
        for _ in range(6):
            claim = Redis(self.config).claim("default")
            self.assertEqual((claim.id, recovery.call(self.config)), ("job", 1))
        self.assertEqual((self.ready(), self.redis.call("KEYS", "solid_jobs:crashes:*")), (["job"], []))

    def test_redis_may_refuse_to_count_the_crashes(self):
        self.redis.call("ACL", "SETUSER", "server", "reset", "on", ">secret", "+@all", "~solid_jobs:[^c]*", "~solid_jobs:ch*")
        self.addCleanup(self.redis.call, "ACL", "DELUSER", "server")
        limited = self.other(REDIS_URL.replace("//", "//server:secret@"))
        self.push("poison")
        for _ in range(6):
            self.server_with(1, limited)
            self.assertEqual(recovery.call(limited), 1)
        self.assertEqual(self.ready(), ["poison"])
        self.assertEqual(self.logged(r"^WARNING SolidJobs cannot count the crashes of its jobs, because Redis refuses the keys "
                                     r"solid_jobs:crashes:\*"), 6)

    # What a stop does

    def test_only_the_job_of_a_worker_that_has_ended_by_itself_is_counted(self):
        self.config.concurrency = 2
        self.config.shutdown_timeout = 0.5
        server = self.serve()
        MarkedTask.enqueue(self.file, "long", "wait", 60)
        wait_for(self.marks)
        id = EndsItsWorker.enqueue()
        wait_for(lambda: self.events("worker.degraded"))
        server.stop()
        self.redis = self.config.redis_pool
        self.assertEqual((self.crashes(id), self.redis.call("KEYS", "solid_jobs:crashes:*")), (["1"], [keyspace.crashes(id)]))
        self.assertEqual([(event["job_id"], event["jobs_in_progress"]) for event in self.events("job.crashed")], [(id, 1)])
        self.assertEqual(len(self.ready()), 2)

    def test_the_jobs_that_a_stop_has_to_interrupt_are_not_counted(self):
        self.config.shutdown_timeout = 1.0
        self.stop_while_a_job_runs(self.serve())

    @needs_engine
    def test_the_end_of_a_worker_of_solid_engine_does_not_accuse_the_job_of_the_redis_worker_with_its_number(self):
        engine = SolidEngineServer()
        self.addCleanup(engine.close)
        self.config.channels = ["default", "engine"]
        self.config.backends = {"engine": {"adapter": "solid_engine", "url": engine.url}}
        self.config.channel_backends = {"engine": "engine"}
        self.config.shutdown_timeout = 1.0
        server = self.serve()
        EndsItsWorker.with_options(channel="engine").enqueue()
        wait_for(lambda: self.events("worker.degraded"))
        self.assertEqual(server.degraded, ["worker engine:0"])
        self.stop_while_a_job_runs(server)

    def stop_while_a_job_runs(self, server):
        id = MarkedTask.enqueue(self.file, "long", "wait", 60)
        wait_for(self.marks)
        stop = threading.Thread(target=server.stop)
        stop.start()
        try:
            [claim] = wait_for(lambda: [claim for claim in self.held(self.config.identity) if claim.get("stopping")])
            # Its process could end now.
            self.redis.call("DEL", keyspace.node(self.config.identity))
            self.assertEqual((claim["task_id"], recovery.call(self.config)), (id, 1))
        finally:
            stop.join()
        self.redis = self.config.redis_pool
        self.assertEqual((self.ready(), self.redis.call("KEYS", "solid_jobs:crashes:*"), self.events("job.crashed")), ([id], [], []))

    def test_a_stop_goes_on_when_redis_refuses_its_marks(self):
        relay = LossyRedis(REDIS_URL)
        self.addCleanup(relay.close)
        relay.refuse('claim["stopping"] = true', "ERR not now")
        self.config = self.other(relay.url)
        self.serve().stop()
        self.assertEqual(self.logged("could not tell Redis that this server stops: RedisCommandError: ERR not now"), 1)

    def test_the_scheduler_tells_the_application_what_it_has_done(self):
        Application.received.clear()
        self.config.instrumenter = Application()
        with beat_interval(0.05):
            self.push("poison")
            for _ in range(3):
                self.crash()
            self.server_with(1)
            write_beat(self.redis, "elsewhere:1:server4", silence=59)
            server = Conductor(self.config, stop_grace=5.0)
            server._start_worker = lambda *_arguments: None
            server.start()
            self.addCleanup(server.stop)
            wait_for(lambda: self.abandoned() and "dead" in self.config.instrumenter.names())
        [dead] = [payload for name, payload in Application.received if name == "job.dead"]
        self.assertEqual((dead["job_id"], dead["node_id"]), ("poison", "elsewhere:1:server4"))
        self.assertEqual(self.logged("has abandoned job poison"), 1)

    # Real servers

    def serve_until_the_end(self, *options):
        """Returns how many servers have been killed until the long job has ended and the deadly one is abandoned."""
        environment = {**os.environ, "REDIS_URL": REDIS_URL, "PYTHONPATH": os.pathsep.join([os.path.join(ROOT, "src"), ROOT])}

        def done():
            return self.redis.call("GET", "test:deadly:ended") == "1" and self.abandoned()

        for deaths in range(6):
            process = subprocess.Popen([sys.executable, "-m", "solid_jobs", "-r", "tests.support.deadly", *options],
                                       env=environment, cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            try:
                wait_for(lambda: process.poll() is not None or done(), timeout=60)
                if process.poll() is None:
                    process.terminate()
                    self.assertEqual(process.wait(60), 0)
                    return deaths
            finally:
                process.kill()
                process.wait()
            self.assertEqual(process.returncode, -signal.SIGKILL)
            for identity in self.redis.call("SMEMBERS", keyspace.NODES):
                self.redis.call("DEL", keyspace.node(identity))  # as if their last beat were old
        self.fail(f"{deaths + 1} servers have ended")

    def test_a_job_that_kills_its_server_is_abandoned_and_the_others_end(self):
        long = Long.enqueue(3)
        deadly = Deadly.enqueue()
        self.assertEqual(self.serve_until_the_end("-c", "2"), 4)
        self.assertEqual(self.abandoned(), [(deadly, 4)])
        self.assertEqual((self.redis.call("GET", "test:deadly:together"), self.redis.call("GET", "test:deadly:alone")), ("3", "1"))
        self.assertEqual((self.redis.call("KEYS", "solid_jobs:node:*"), self.crashes(long)), ([], ["2", "2", "2"]))


def tearDownModule():
    settings.reset()
    gateway.shutdown()


if __name__ == "__main__":
    unittest.main()
