import time
import uuid

from .. import keyspace
from ..utilities import dump_json
from .base import Base


class Redis(Base):
    """The original storage in Redis, behind the backend contract. Publishing goes through the same pipeline as without
    a backend."""

    capabilities = ("scheduling", "crash_recovery")

    def __init__(self, config, owned=False):
        """``owned``: the configuration belongs to this adapter (a Redis with its own url) and is closed with it."""
        self.config = config
        self.owned = owned
        self._claimers = {}

    def enqueue(self, envelope, **options):
        item = {"channel": "default", **envelope}
        item["id"] = item.get("id") or str(uuid.uuid4())
        self.enqueue_many([item])
        return {"id": item["id"], "duplicate": False}

    def enqueue_many(self, envelopes):
        from ..publisher import Publisher

        publisher = Publisher(self.config)
        publisher.release_publications([(self.config, publisher.persist_redis(envelopes))])
        return []

    def claim(self, channel="default"):
        return self._claimer(str(channel)).next()

    def ack(self, claim):
        return claim.complete()

    def retry_job(self, claim, delay=None):
        payload = dump_json({**claim.envelope, "channel": claim.channel})
        self.config.redis_pool.idempotent_call("ZADD", keyspace.RETRIES, time.time() + float(delay or 0), payload)
        return claim.complete()

    def recover(self):
        from ..recovery import call

        return call(self.config)

    def close(self):
        self._claimers.clear()
        if self.owned:
            self.config.close()

    def _claimer(self, channel):
        if channel not in self._claimers:
            from ..claim import Claim

            scoped = self.config.scoped_to(channel)
            self._claimers[channel] = Claim(scoped, identity=self.config.identity, processor_id=f"backend-{channel}")
        return self._claimers[channel]
