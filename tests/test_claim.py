"""How a worker takes a job: from a channel that also holds something else than jobs, after a call that Redis has run too late,
and while its channels are paused."""
import json
import re
import time
import unittest

from solid_jobs import Blueprint, Conductor, QuarantinedTasks, RedisCommandError, gateway, keyspace, publication_barrier, settings
from solid_jobs.backends import Redis
from solid_jobs.catalog import Channel
from solid_jobs.claim import RESERVE, Claim
from tests.helpers import REDIS_URL, IsolatedTestCase, wait_for
from tests.support.jobs import RecordTask

CHANNEL = keyspace.channel("default")
CLAIMED = keyspace.claimed("host:1:x", 0)
CLAIMS = keyspace.claims("host:1:x")
RECORD = b'"task":"tests.support.jobs.RecordTask"'


def nested(depth):
    return b'{"id":"deep",%s,"arguments":%s1%s}' % (RECORD, b"[" * depth, b"]" * depth)


# What a channel can hold instead of a job, with the reason given in the quarantine. Redis and Python do not refuse the same
# JSON: Python reads neither a line break within a text nor more than 4300 digits, and Redis neither half of a surrogate pair
# nor 1001 levels.
UNREADABLE = {
    b"{broken": "invalid_json",
    b"": "invalid_json",
    b"\xff\xfe": "invalid_json",
    b'{"id":"line",%s,"arguments":["a\nb"]}' % RECORD: "invalid_json",
    b'{"id":"digits",%s,"arguments":[%s]}' % (RECORD, b"9" * 4301): "invalid_json",
    b'{"id":"half",%s,"arguments":["\\ud800"]}' % RECORD: "invalid_json",
    nested(1000): "invalid_json",
    nested(100_000): "invalid_json",
    b"[]": "not_an_object",
    b"null": "not_an_object",
    b'"text"': "not_an_object",
    b'{%s,"arguments":[]}' % RECORD: "missing_id",
    b'{"id":null,%s,"arguments":[]}' % RECORD: "missing_id",
    b'{"id":["list"],%s,"arguments":[]}' % RECORD: "missing_id",
    b'{"id":true,%s,"arguments":[]}' % RECORD: "missing_id",
}
LINE = next(raw for raw in UNREADABLE if b'"line"' in raw)


def job(id, **more):
    return json.dumps({"id": id, "task": "tests.support.jobs.RecordTask", "arguments": [id], "channel": "default", **more})


def as_bytes(raw):
    return raw if isinstance(raw, bytes) else raw.encode()


class ClaimTest(IsolatedTestCase):
    def setUp(self):
        self.redis_config()

    def claimer(self, config=None):
        return Claim(config or self.config, identity="host:1:x", processor_id=0)

    def push(self, *entries):
        """The first one is the oldest one."""
        self.redis.call("LPUSH", CHANNEL, *entries)

    def take(self, claims, calls):
        """The ids of the jobs that some calls give, each one completed at once."""
        ids = []
        for _ in range(calls):
            record = claims.next()
            if record is not None:
                ids.append(record.id)
                self.assertTrue(record.complete())
        return ids

    def take_all(self, claims=None):
        """Completes all jobs that can be taken, and returns their ids."""
        claims, ids = claims or self.claimer(), []
        while True:
            before = self.redis.call("LLEN", CHANNEL)
            taken = self.take(claims, 1)
            ids += taken
            if not taken and self.redis.call("LLEN", CHANNEL) == before:
                return ids

    def waiting(self, channel="default"):
        return sorted(map(as_bytes, self.redis.execute(["LRANGE", keyspace.channel(channel), 0, -1], exact=True)))

    def leftovers(self):
        return self.redis.call("KEYS", "*claim*")

    def quarantined(self):
        return sorted((as_bytes(entry.raw), entry.reason) for entry in QuarantinedTasks(self.config))

    def logged(self, pattern):
        return len([line for line in self.lines if re.search(pattern, line)])

    # Entries that are not jobs

    def unreadable_entries(self):
        for index, raw in enumerate(UNREADABLE):
            self.push(raw, job(f"good-{index}"))
        self.assertEqual(self.take_all(), [f"good-{index}" for index in range(len(UNREADABLE))])
        self.assertEqual(self.quarantined(), sorted(UNREADABLE.items()))
        self.assertEqual(self.observer.names().count("quarantined"), len(UNREADABLE))
        self.assertEqual(self.leftovers(), [])

    def test_an_entry_that_is_not_a_job_goes_to_the_quarantine(self):
        self.unreadable_entries()

    def test_an_entry_that_is_not_a_job_goes_to_the_quarantine_without_reliable_fetch(self):
        self.config.reliable_fetch = False
        self.unreadable_entries()

    def refused_quarantine(self, entries, **options):
        """An ACL that lists the keys of an older version refuses the quarantine until somebody corrects it."""
        self.push(entries[0], job("first"), entries[1], job("second"))
        self.redis.call("LPUSH", keyspace.channel("urgent"), "{broken")
        self.redis.call("ACL", "SETUSER", "engine", "reset", "on", ">secret", "+@all", "~solid_jobs:[^q]*")
        self.addCleanup(self.redis.call, "ACL", "DELUSER", "engine")
        limited = Blueprint(redis_url=REDIS_URL.replace("//", "//engine:secret@"), concurrency=1, channels=["urgent", "default"])
        limited.channel_order = "priority"
        for name, value in options.items():
            setattr(limited, name, value)
        self.addCleanup(limited.close)
        claims = self.claimer(limited)

        self.assertEqual(self.take(claims, 6), ["first", "second"])
        self.assertEqual(self.waiting(), sorted(entries), "the entries stay in their channel")
        self.assertEqual((self.waiting("urgent"), self.leftovers()), ([b"{broken"], []))
        self.assertEqual(self.logged("could not move an entry .* NOPERM"), 1, "one error per minute is enough")

        self.redis.call("ACL", "SETUSER", "engine", "~*")
        self.assertEqual(self.take(claims, 6), [])
        self.assertEqual(self.quarantined(), sorted((raw, UNREADABLE[raw]) for raw in (*entries, b"{broken")))
        self.assertEqual(self.waiting(), [])

    def test_a_refused_quarantine_stops_neither_the_jobs_of_its_channel_nor_the_other_channels(self):
        self.refused_quarantine([b"{broken", LINE])

    def test_a_refused_quarantine_stops_no_job_without_reliable_fetch(self):
        self.refused_quarantine([b"{broken", b"[]"], reliable_fetch=False)  # an entry that only Python refuses has left its channel

    def test_the_quarantine_of_an_entry_is_announced(self):
        self.push('{"task":"X","channel":"default","arguments":[]}', "{broken", "{broken", "{broken")
        self.take_all()
        announced = [payload for name, payload in self.observer.events if name == "job.quarantined"]
        self.assertEqual(sorted(payload["reason"] for payload in announced), ["invalid_json"] * 3 + ["missing_id"])
        self.assertEqual({payload["source"] for payload in announced}, {CHANNEL})
        self.assertEqual(self.logged("to the quarantine"), 1, "one warning per minute is enough")

    def test_a_server_goes_on_after_entries_that_python_cannot_read_and_jobs_without_an_id(self):
        self.config.requires = ["tests.support.jobs"]
        self.push('{"task":"X","channel":"default","arguments":[]}', LINE, "{broken")
        RecordTask.enqueue("good")
        server = Conductor(self.config, stop_grace=3.0).start()
        self.addCleanup(server.stop)
        wait_for(lambda: self.redis.call("SISMEMBER", "test:done", "good") == 1)
        self.assertEqual(QuarantinedTasks(self.config).size(), 3)
        self.assertEqual(server.stop(), [{"status": "stopped", "processed": 1, "failed": 0}])

    def test_an_entry_that_is_not_a_job_waits_behind_the_jobs_of_a_publication(self):
        """Only the oldest one is moved."""
        self.push(job("waiting", **{publication_barrier.FIELD: "unfinished"}), "{broken", job("next"))
        self.redis.call("SET", f"{keyspace.PUBLICATION_PREFIX}unfinished", "owner", "PX", publication_barrier.TIMEOUT_MS)
        self.assertEqual((self.take_all(), self.quarantined()), (["next"], []))
        self.redis.call("DEL", f"{keyspace.PUBLICATION_PREFIX}unfinished")
        self.assertEqual((self.take_all(), self.quarantined()), (["waiting"], [(b"{broken", "invalid_json")]))

    def test_an_acknowledgement_that_meets_an_entry_that_is_not_a_job_counts_and_the_next_job_is_taken(self):
        self.push(job("first"), "{broken", job("second"))
        claims, results = self.claimer(), []
        claims.defer_ack(claims.next(), results.append)
        self.assertIsNone(claims.next())
        self.assertEqual((results, claims.next().id), ([True], "second"))

    # A reservation that Redis runs late

    def late_reservation(self):
        """The call of a worker that Redis has received long after it was sent."""
        return self.redis.call("EVAL", RESERVE, 4, CHANNEL, CLAIMED, CLAIMS, keyspace.ATTEMPTS,
                               "late-token", "host:1:x", 0, time.time(), keyspace.PUBLICATION_PREFIX, 3)

    def test_a_late_reservation_takes_nothing_while_the_worker_has_a_job(self):
        self.push(job("first"), job("second"))
        claims = self.claimer()
        first = claims.next()
        self.assertEqual(self.late_reservation(), 0)
        self.assertTrue(first.complete(), "the first reservation was replaced")
        self.assertEqual((self.take_all(claims), self.leftovers()), (["second"], []))

    def test_a_late_reservation_is_taken_over_by_its_worker(self):
        for deferred in (False, True):
            with self.subTest(deferred_acknowledgement=deferred):
                self.redis.call("FLUSHDB")
                self.observer.events.clear()
                self.push(job("first"), job("second"), job("third"))
                claims = self.claimer()
                first = claims.next()
                if deferred:
                    claims.defer_ack(first, lambda _acknowledged: None)
                first.complete()
                self.late_reservation()
                second = claims.next()
                self.assertEqual((second.id, second.claim_token, second.attempt), ("second", "late-token", 1))
                reserved = [payload for name, payload in self.observer.events if name == "job.reserved"]
                self.assertEqual([(each["job_id"], each["attempt"]) for each in reserved], [("first", 1), ("second", 1)])
                self.assertTrue(second.complete())
                self.assertEqual((self.take_all(claims), self.leftovers()), (["third"], []))

    def test_the_redis_backend_gives_no_second_job_before_the_end_of_the_first(self):
        """To a program that asks too early."""
        self.push(job("first"), job("second"))
        backend = Redis(self.config)
        first = backend.claim("default")
        self.assertIsNone(backend.claim("default"))
        self.assertTrue(backend.ack(first), "the first reservation was replaced")
        self.assertEqual(backend.claim("default").id, "second")

    # Redis cannot store the reservation, or the channels are paused

    def test_a_job_stays_in_its_channel_when_redis_cannot_store_its_reservation(self):
        for key in (CLAIMED, CLAIMS, keyspace.ATTEMPTS):
            with self.subTest(key):
                self.redis.call("FLUSHDB")
                self.push(job("kept"))
                self.redis.call("SET", key, "neither a list nor a hash")
                with self.assertRaises(RedisCommandError):
                    self.claimer().next()
                self.assertEqual(self.waiting(), [job("kept").encode()])
                self.assertEqual(self.redis.call("EXISTS", CLAIMED), 1 if key == CLAIMED else 0)

    def test_a_worker_whose_channels_are_all_paused_takes_nothing_until_one_is_resumed(self):
        Channel("default", self.config).pause()
        self.push(job("waiting"))
        claims = self.claimer()
        self.assertIsNone(claims.next())
        Channel("default", self.config).resume()
        claims.paused_refresh_at = 0.0  # instead of 5 seconds
        self.assertEqual(self.take_all(claims), ["waiting"])


def tearDownModule():
    settings.reset()
    gateway.shutdown()


if __name__ == "__main__":
    unittest.main()
