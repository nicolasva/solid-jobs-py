"""Conformance tests against a real solid-engine-server (set SOLID_ENGINE_BIN)."""
import os
import subprocess
import tempfile
import time
import unittest
import uuid

from solid_jobs.backends import SolidEngine, SolidEngineError
from tests.support.solid_engine import wait_until_it_listens

BIN = os.environ.get("SOLID_ENGINE_BIN")


@unittest.skipUnless(BIN and os.access(BIN, os.X_OK), "SOLID_ENGINE_BIN not set")
class SolidEngineBackendTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.sock = os.path.join(self.dir.name, "engine.sock")
        cfg = os.path.join(self.dir.name, "engine.toml")
        with open(cfg, "w") as f:
            f.write(f'[server]\nunix_socket = "{self.sock}"\ntcp_addr = "127.0.0.1:0"\n')
        self.proc = subprocess.Popen([BIN, "--config", cfg], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        wait_until_it_listens(self.sock, self.proc)
        self.backend = SolidEngine(f"unix://{self.sock}")

    def tearDown(self):
        self.backend.close()
        self.proc.terminate()
        self.proc.wait()
        self.dir.cleanup()

    def envelope(self, **extra):
        return {"task": "Demo", "arguments": [1], "channel": "default", **extra}

    def test_enqueue_claim_ack(self):
        result = self.backend.enqueue(self.envelope())
        self.assertFalse(result["duplicate"])
        lease = self.backend.claim()
        self.assertEqual(lease.envelope["id"], result["id"])
        self.assertTrue(self.backend.ack(lease))
        self.assertEqual(self.backend.job(result["id"])["state"], "completed")
        self.assertIsNone(self.backend.claim())

    def test_idempotent_enqueue(self):
        job_id = str(uuid.uuid4())
        self.backend.enqueue(self.envelope(id=job_id))
        self.assertTrue(self.backend.enqueue(self.envelope(id=job_id))["duplicate"])

    def test_nack_retries_and_stale_ack_rejected(self):
        self.backend.enqueue(self.envelope())
        first = self.backend.claim()
        self.backend.nack(first, delay=0)
        with self.assertRaises(SolidEngineError) as ctx:
            self.backend.ack(first)
        self.assertEqual(ctx.exception.code, "stale_reservation")
        second = self.backend.claim()
        self.assertEqual(second.attempts, 2)
        self.assertGreater(second.fencing_token, first.fencing_token)

    def test_schedule_extend_cancel_stats(self):
        scheduled = self.backend.schedule(self.envelope(), run_at=time.time() + 60)
        self.assertIsNone(self.backend.claim())
        self.assertEqual(self.backend.job(scheduled["id"])["state"], "scheduled")
        self.backend.cancel(scheduled["id"])
        self.assertEqual(self.backend.job(scheduled["id"])["state"], "cancelled")
        self.backend.enqueue(self.envelope())
        lease = self.backend.claim(lease_ms=1000)
        before = lease.lease_deadline
        self.assertGreater(self.backend.extend_lease(lease, lease_ms=60_000), before)
        stats = self.backend.stats()
        self.assertEqual((stats["claimed"], stats["pushed"]), (1, 2))


if __name__ == "__main__":
    unittest.main()
