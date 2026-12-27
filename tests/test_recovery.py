"""Recovery gives back the jobs of the servers that are gone, not those of a server that Redis has not heard for a moment."""
import contextlib
import json
import os
import re
import shutil
import socket
import tempfile
import threading
import time
import unittest

from solid_jobs import Blueprint, Conductor, QuarantinedTasks, gateway, keyspace, recovery, settings
from solid_jobs.claim import Claim
from solid_jobs.timer import Timer
from tests.helpers import REDIS_URL, IsolatedTestCase, Observer, wait_for
from tests.support.jobs import MarkedTask, RecordTask
from tests.support.liveness import beat_interval, write_beat, write_lasting_beat
from tests.support.lossy_redis import LossyRedis

DEFAULT = keyspace.channel("default")
DEAD = f"{socket.gethostname()}:999999:dead"
FAR = "other-host:1:dead"

# What a claimed list can hold instead of a job, with the reason given in the quarantine.
UNREADABLE = {
    b"{broken": "invalid_json",
    b"": "invalid_json",
    b"\xff\xfe": "invalid_json",
    b'{"id":"line","channel":"default","arguments":["a\nb"]}': "invalid_json",
    b'{"id":"deep","channel":"default","arguments":%s1%s}' % (b"[" * 1_000_000, b"]" * 1_000_000): "invalid_json",
    b"[1]": "not_an_object",
    b'{"channel":"default"}': "missing_id",
    b'{"id":"lost"}': "missing_channel",
    b'{"id":"list","channel":["default"]}': "missing_channel",
}


def as_bytes(raw):
    return raw if isinstance(raw, bytes) else raw.encode()


class RecoveryTest(IsolatedTestCase):
    def setUp(self):
        self.redis_config()
        directory = tempfile.mkdtemp(prefix="sj-recovery-")
        self.addCleanup(shutil.rmtree, directory)
        self.file = os.path.join(directory, "marks")
        open(self.file, "w").close()

    def marks(self):
        with open(self.file) as file:
            return sorted(file.read().split())

    def ids(self, key):
        return [json.loads(raw)["id"] for raw in self.redis.call("LRANGE", key, 0, -1)]

    def ready(self):
        return sorted(self.ids(DEFAULT))

    def claimed(self):
        return self.redis.call("KEYS", f"{keyspace.PREFIX}:node:*:claimed:*")

    def logged(self, pattern):
        return any(re.search(pattern, line) for line in self.lines)

    def claim_of(self, identity, id, executor=0, channel="default"):
        """A job that this server has taken and not finished."""
        job = {"id": id, "task": "tests.support.jobs.MarkedTask", "arguments": [self.file, id], "channel": channel}
        self.redis.call("LPUSH", keyspace.claimed(identity, executor), json.dumps(job))

    def other(self, redis_url=REDIS_URL, **options):
        """The configuration of another server, which can reach Redis at another address."""
        config = Blueprint(redis_url=redis_url, concurrency=1)
        config.requires = ["tests.support.jobs"]
        config.poll_interval_average = 0.05
        for name, value in options.items():
            setattr(config, name, value)
        self.addCleanup(config.close)
        return config

    def serve(self, config):
        server = Conductor(config, stop_grace=2.0).start()
        self.addCleanup(server.stop)
        return server

    def restricted(self, rule):
        """The same Redis, with a user that cannot run one command."""
        self.redis.call("ACL", "SETUSER", "server", "reset", "on", ">secret", "~*", "&*", "+@all", rule)
        self.addCleanup(self.redis.call, "ACL", "DELUSER", "server")
        return self.other(REDIS_URL.replace("//", "//server:secret@"))

    def relay(self):
        relay = LossyRedis(REDIS_URL)
        self.addCleanup(relay.close)
        return relay

    @staticmethod
    @contextlib.contextmanager
    def outage(relay):
        target, relay.target = relay.target, ("127.0.0.1", 1)  # nobody listens there
        relay.cut()
        yield
        relay.target = target

    @staticmethod
    @contextlib.contextmanager
    def scheduler(config):
        """The scheduler of a server without its other parts."""
        stop = threading.Event()
        thread = threading.Thread(target=Timer(config).run, args=(stop.is_set,), daemon=True)
        thread.start()
        try:
            yield
        finally:
            stop.set()
            thread.join(5)

    # Who is gone

    def test_a_server_whose_process_is_not_visible_is_gone_after_three_beats(self):
        self.claim_of(DEAD, "job")
        for silence, recovered in ((0, 0), (14, 0), (16, 1)):
            write_beat(self.redis, DEAD, silence)
            self.assertEqual(recovery.call(self.config), recovered, f"silent for {silence} s")
        self.assertEqual(self.ready(), ["job"])

    def test_a_server_of_this_host_whose_process_runs_is_only_gone_with_its_beat(self):
        running = f"{socket.gethostname()}:{os.getpid()}:running"
        self.claim_of(running, "job")
        write_beat(self.redis, running, 59)
        self.assertEqual(recovery.call(self.config), 0)
        self.redis.call("DEL", keyspace.node(running))
        self.assertEqual(recovery.call(self.config), 1)

    def test_the_clocks_of_the_hosts_do_not_matter(self):
        for identity in ("other-host:1:late", "other-host:1:early", DEAD):
            self.claim_of(identity, identity)
        write_beat(self.redis, "other-host:1:late", late=120)
        write_beat(self.redis, "other-host:1:early", late=-120)
        write_beat(self.redis, DEAD, silence=16, late=-120)
        self.assertEqual((recovery.call(self.config), self.ready()), (1, [DEAD]))

    def test_a_beat_without_an_expiry_does_not_last_for_ever(self):
        """The connection was cut within the first beat."""
        for identity, silence in (("other-host:1:recent", 0), ("other-host:1:old", 61)):
            self.claim_of(identity, identity)
            self.redis.call("HSET", keyspace.node(identity), "beat", time.time() - silence)
        self.assertEqual((recovery.call(self.config), self.ready()), (1, ["other-host:1:old"]))

    def test_servers_that_were_cut_from_redis_keep_their_jobs(self):
        relay = self.relay()
        with beat_interval(0.5):
            servers = [self.serve(self.other(relay.url)) for _ in range(2)]
            for name in ("a", "b"):
                MarkedTask.enqueue(self.file, name, "wait", 4)
            wait_for(lambda: len(self.marks()) == 2)
            with self.outage(relay):
                time.sleep(0.3)
                for server in servers:
                    self.redis.call("DEL", keyspace.node(server.identity))
            wait_for(lambda: not self.claimed() and not self.ready())
            self.assertEqual(self.marks(), ["a", "b"])
            for server in servers:
                server.stop()

    def test_a_scheduler_waits_for_three_beats_before_it_judges_the_others_also_after_an_outage(self):
        relay = self.relay()
        config = self.other(relay.url)
        write_lasting_beat(self.redis, config.identity)
        self.claim_of(FAR, "first")
        with beat_interval(0.3):
            started = time.monotonic()
            with self.scheduler(config):
                wait_for(lambda: self.ready() == ["first"])
                self.assertGreaterEqual(time.monotonic() - started, 0.9)
                with self.outage(relay):
                    wait_for(lambda: self.logged("poll failed"))
                    self.claim_of(FAR, "second")
                    restored = time.monotonic()
                wait_for(lambda: self.ready() == ["first", "second"])
                self.assertGreaterEqual(time.monotonic() - restored, 0.9)

    def test_a_scheduler_gives_a_beat_that_has_vanished_the_time_to_come_back(self):
        """The clock of Redis has jumped, or it has started again on an old copy."""
        config = self.other()
        write_lasting_beat(self.redis, config.identity)
        write_beat(self.redis, FAR)
        self.claim_of(FAR, "running")
        self.claim_of(DEAD, "abandoned")
        with beat_interval(0.3), self.scheduler(config):
            wait_for(self.ready)  # it judges the others from now on
            self.redis.call("DEL", keyspace.node(FAR))
            time.sleep(0.5)
            write_beat(self.redis, FAR)
            time.sleep(0.7)
            self.assertEqual(self.ready(), ["abandoned"])
            self.redis.call("DEL", keyspace.node(FAR))
            vanished = time.monotonic()
            wait_for(lambda: self.ready() == ["abandoned", "running"])
            self.assertGreaterEqual(time.monotonic() - vanished, 0.9)

    def test_a_server_that_dies_while_a_scheduler_looks_on_is_gone_as_soon_as_its_beat_has_expired(self):
        silent_since = {}

        def look(silence):
            write_beat(self.redis, FAR, silence)
            if silence >= 60:
                self.redis.call("DEL", keyspace.node(FAR))
            return recovery.call(self.config, silent_since=silent_since)

        self.claim_of(FAR, "job")
        with beat_interval(0.1):
            self.assertEqual([look(31), look(4), look(60)], [0, 0, 0], "it has beaten in between")
            look(4)
            look(31)
            time.sleep(0.3)
            self.assertEqual((look(59), look(60), self.ready()), (0, 1, ["job"]))
            recovery.call(self.config, silent_since=silent_since)
            self.assertEqual(silent_since, {})

    def test_a_scheduler_whose_own_beat_does_not_arrive_judges_nobody(self):
        config = self.other()
        self.claim_of(FAR, "abandoned")
        with beat_interval(0.1), self.scheduler(config):
            time.sleep(1)
            self.assertEqual(self.ready(), [])
            write_lasting_beat(self.redis, config.identity)
            wait_for(self.ready)

    def test_a_scheduler_never_takes_back_the_jobs_of_its_own_server(self):
        config = self.other()
        self.claim_of(config.identity, "mine")
        self.claim_of(FAR, "abandoned")
        write_lasting_beat(self.redis, config.identity)
        with beat_interval(0), self.scheduler(config):
            wait_for(self.ready)
            self.redis.call("DEL", keyspace.node(config.identity))  # a suspended process
            time.sleep(0.3)
        self.assertEqual((self.ready(), self.claimed()), (["abandoned"], [keyspace.claimed(config.identity, 0)]))

    def test_a_start_leaves_the_servers_of_the_other_hosts_to_its_scheduler(self):
        """They have no beat after an outage."""
        self.claim_of(FAR, "far")
        self.claim_of(DEAD, "near")
        self.serve(self.other(poll_interval_average=3600))
        wait_for(self.marks)
        time.sleep(0.3)
        self.assertEqual((self.marks(), self.ids(keyspace.claimed(FAR, 0))), (["near"], ["far"]))
        self.assertEqual(recovery.call(self.config), 1)

    def test_a_start_takes_back_the_jobs_left_by_a_previous_server_of_this_process(self):
        config = self.other()
        self.claim_of(config.identity, "left", executor=5)
        write_beat(self.redis, config.identity)
        self.serve(config)
        wait_for(lambda: self.marks() and not self.claimed())
        self.assertEqual(self.marks(), ["left"])

    def test_a_stop_that_gives_back_its_own_jobs_leaves_the_other_servers_alone(self):
        config = self.other()
        self.claim_of(config.identity, "mine")
        self.claim_of(FAR, "running")  # without a beat after an outage
        Conductor(config)._give_back_claims()
        self.assertEqual((self.ready(), self.ids(keyspace.claimed(FAR, 0))), (["mine"], ["running"]))

    # What it moves

    def test_an_unreadable_claim_goes_to_the_quarantine_and_the_others_come_back(self):
        for index, raw in enumerate(UNREADABLE):
            self.claim_of(DEAD, f"first-{index}", index)
            self.redis.call("LPUSH", keyspace.claimed(DEAD, index), raw)
            self.claim_of(DEAD, f"last-{index}", index)
        self.assertEqual(recovery.call(self.config), 2 * len(UNREADABLE))
        self.assertEqual(self.ready(), sorted(f"{name}-{index}" for name in ("first", "last") for index in range(len(UNREADABLE))))
        self.assertEqual(self.claimed(), [])
        self.assertEqual({as_bytes(entry.raw): entry.reason for entry in QuarantinedTasks(self.config)}, UNREADABLE)
        self.assertEqual(self.observer.names().count("quarantined"), len(UNREADABLE))
        self.assertTrue(self.logged(r"moved an entry of \S+ to the quarantine"), self.lines)

    def test_a_job_that_redis_refuses_stays_claimed_and_the_others_come_back(self):
        self.redis.call("SET", keyspace.channel("odd"), "not a list")
        self.claim_of(DEAD, "refused", channel="odd")
        self.claim_of(DEAD, "free", 1)
        self.serve(self.other())
        wait_for(self.marks)
        self.assertEqual((self.marks(), self.ids(keyspace.claimed(DEAD, 0))), (["free"], ["refused"]))
        self.assertTrue(self.logged(r"could not give back the jobs of \S+:claimed:0"), self.lines)

    def test_a_server_starts_when_redis_refuses_to_judge_the_other_nodes(self):
        self.claim_of(DEAD, "left")
        MarkedTask.enqueue(self.file, "runs")
        self.serve(self.restricted("-pttl"))
        wait_for(self.marks)
        self.assertEqual((self.marks(), self.ids(keyspace.claimed(DEAD, 0))), (["runs"], ["left"]))
        self.assertTrue(self.logged(r"could not give back the jobs of \S+:dead, they stay there: .*NOPERM"), self.lines)

    def test_a_reservation_made_during_the_recovery_is_kept(self):
        """By a server that was only slow."""
        owner = Claim(self.config, identity="other-host:1:slow", processor_id=0)
        RecordTask.enqueue(1)
        first = owner.next()
        RecordTask.enqueue(2)
        taken = []
        self.config.instrumenter = observer = Observer()
        observer.instrument = lambda name, payload: name == "job.recovered" and taken.append(taken or owner.next())
        self.assertEqual(recovery.call(self.config), 1)
        [second] = taken
        self.assertEqual(second.envelope["arguments"], [2])
        self.assertFalse(first.complete())
        self.assertTrue(second.complete(), "the reservation was erased")
        self.assertEqual((self.ready(), self.claimed()), ([first.id], []))

    def test_a_lost_reply_to_a_restoration_gives_each_job_back_once(self):
        relay = self.relay()
        config = self.other(relay.url)
        config.instrumenter = observer = Observer()
        for id in ("a", "b"):
            self.claim_of(DEAD, id)
        self.redis.call("SCRIPT", "FLUSH")
        lost = relay.lose_reply('redis.call("rpush", ')
        self.assertEqual((recovery.call(config), lost.hits), (2, 1))
        self.assertEqual([(name, payload["job_id"]) for name, payload in observer.events],
                         [("job.recovered", "a"), ("job.recovered", "b")])
        self.assertEqual((self.ready(), self.claimed()), (["a", "b"], []))
        self.assertEqual(self.redis.call("KEYS", f"{keyspace.PUBLICATION_PREFIX}*"), [], "a barrier would hold the job back")

    def test_a_job_comes_back_byte_for_byte(self):
        payloads = [
            b'{"task":"X","id":"numbers","channel":"default","arguments":[12345678901234567,0.30000000000000004,1.0,1e3]}',
            b'{"channel":"default","arguments":[[],{"list":[]},{},null],"task":"X","id":"empty"}',
            '{ "id": "text", "channel": "default", "task": "X", "arguments": ["\\u00e9/\\/ é"] }'.encode(),
            b'{"id":"current","channel":"default","task":"X","arguments":[],"_solid_jobs_publication":"0123456789abcdef"}',
            b'{"id":"odd","channel":"default","task":"X","arguments":[],"_solid_jobs_publication":[1]}',
            b'{"id":"bytes","channel":"default","task":"X","arguments":["\xff"]}',
        ]
        for index, payload in enumerate(payloads):
            self.redis.call("LPUSH", keyspace.claimed(DEAD, index), payload)
        self.assertEqual(recovery.call(self.config), len(payloads))
        stored = self.redis.execute(["LRANGE", DEFAULT, 0, -1], exact=True)
        self.assertEqual(sorted(map(as_bytes, stored)), sorted(payloads))
        self.assertEqual(self.redis.call("KEYS", f"{keyspace.PUBLICATION_PREFIX}*"), [])
        claims, taken = Claim(self.config, identity="host:1:x", processor_id=0), []
        for _ in payloads:
            record = claims.next()
            taken.append(record.id)
            self.assertTrue(record.complete())
        self.assertEqual(sorted(taken), ["bytes", "current", "empty", "numbers", "odd", "text"])


def tearDownModule():
    settings.reset()
    gateway.shutdown()


if __name__ == "__main__":
    unittest.main()
