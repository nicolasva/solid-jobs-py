import json
import os
import socket
import time

from . import keyspace

INTERVAL = 5
TTL = 60


class Heartbeat:
    """Publishes node liveness, busy executors and processed/failed counters."""

    def __init__(self, config, identity, started_at, concurrency):
        self.config = config
        self.identity = identity
        self.started_at = started_at
        self.concurrency = concurrency

    def beat(self, quiet=False, work=None, processed=0, failed=0):
        work = work or {}
        now = time.time()
        info = {
            "hostname": socket.gethostname(), "pid": os.getpid(), "started_at": self.started_at,
            "channels": [name for name, _ in self.config.redis_channel_entries], "labels": [],
            "identity": self.identity,
        }
        node_key = keyspace.node(self.identity)
        work_key = keyspace.node_work(self.identity)
        busy = self.config.redis_pool.call("HLEN", work_key)
        with self.config.redis_pool.pipelined() as pipeline:
            # Only a beat without these two is safe to repeat.
            if processed > 0:
                pipeline.call("INCRBY", keyspace.PROCESSED, processed)
            if failed > 0:
                pipeline.call("INCRBY", keyspace.FAILED, failed)
            pipeline.idempotent_call("SADD", keyspace.NODES, self.identity)
            pipeline.idempotent_call("HSET", node_key, "info", json.dumps(info), "beat", now, "busy", busy,
                                     "quiet", "true" if quiet else "false", "concurrency", self.concurrency)
            pipeline.idempotent_call("EXPIRE", node_key, TTL)
            pipeline.idempotent_call("DEL", work_key)
            if work:
                pipeline.idempotent_call("HSET", work_key, *[part for item in work.items() for part in item])
            pipeline.idempotent_call("EXPIRE", work_key, TTL)
        return now

    def cleanup(self):
        try:
            with self.config.redis_pool.pipelined() as pipeline:
                pipeline.idempotent_call("SREM", keyspace.NODES, self.identity)
                pipeline.idempotent_call("DEL", keyspace.node(self.identity))
                pipeline.idempotent_call("DEL", keyspace.node_work(self.identity))
        finally:
            self.config.close()
