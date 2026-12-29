import threading

from .solid_engine import SolidEngineConnectionError, SolidEngineError

RETRY = 1.0


class LeaseKeeper:
    """Extends the lease of the running job, so that the engine does not give it to another worker."""

    def __init__(self, backend, logger):
        self.backend = backend
        self.logger = logger
        self.interval = backend.lease_ms / 3_000
        self._lease = None
        self._thread = None
        self._closed = threading.Event()

    def hold(self, lease):
        self._lease = lease
        if self._thread is None:
            self._thread = threading.Thread(target=self._run, name="solid-jobs-lease")
            self._thread.start()

    def release(self):
        """An extension that is on its way ends before the next request of the worker: they share the connection."""
        self._lease = None

    def close(self):
        self._lease = None
        self._closed.set()
        if self._thread is not None:
            self._thread.join()

    def _run(self):
        delay = self.interval
        while not self._closed.wait(delay):
            delay = self.interval if self._extend() else min(RETRY, self.interval)

    def _extend(self):
        """Returns False when the engine did not answer: it is asked again soon, as long as the lease can be alive."""
        lease = self._lease
        if lease is None:
            return True
        try:
            self.backend.extend_lease(lease)
        except SolidEngineConnectionError:
            return False
        except SolidEngineError as error:
            if self._lease is lease:  # otherwise the job has ended meanwhile
                self._lease = None
                self.logger.warning("SolidJobs lost the lease of job %s, another worker may run it too: %s",
                                    lease.id, error)
        except Exception as error:  # this thread goes on: without it, each later job of this worker would lose its lease
            self.logger.warning("SolidJobs could not extend the lease of job %s, trying again: %s: %s",
                                lease.id, type(error).__name__, error)
            return False
        return True
