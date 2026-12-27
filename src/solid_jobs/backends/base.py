from ..errors import NotSupported


class Base:
    """Contract shared by every storage backend. SolidJobs owns the job API; adapters translate these operations to
    their engine.

    A claim is whatever ``claim(channel)`` returns: an object with ``id``, ``channel``, ``envelope`` and ``attempt``. It
    carries the tokens of the reservation, so ``ack`` and ``retry_job`` take the claim and not the id of the job.

    Delivery is at-least-once on every backend. The other guarantees differ: see ``capabilities`` and ``supports()``.
    What a backend cannot do raises NotSupported.
    """

    capabilities = ()

    def enqueue(self, envelope, **options):
        """Stores one job. Returns ``{"id": ..., "duplicate": ...}``."""
        raise NotImplementedError

    def schedule(self, envelope, run_at, **options):
        """Stores a job that becomes ready at ``run_at`` (seconds since the epoch)."""
        return self.enqueue({**envelope, "run_at": float(run_at)}, **options)

    def enqueue_many(self, envelopes):
        for envelope in envelopes:
            self.enqueue(envelope)
        return []

    def claim(self, channel="default"):
        """Reserves the next ready job of ``channel``, or returns None."""
        raise NotImplementedError

    def ack(self, claim):
        raise NotImplementedError

    def retry_job(self, claim, delay=None):
        """Gives a claimed job back; it is ready again after ``delay`` seconds (None: the policy of the backend)."""
        raise NotImplementedError

    def fail_job(self, claim):
        """Ends a claimed job for good."""
        raise NotSupported(f"{type(self).__name__} cannot fail jobs natively")

    def get_job(self, job_id):
        raise NotSupported(f"{type(self).__name__} cannot look up jobs by id")

    def recover(self):
        """Takes back the jobs of workers that are gone. Returns their number."""
        return 0

    def supports(self, capability):
        return capability in self.capabilities

    def close(self):
        pass
