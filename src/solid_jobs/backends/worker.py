import queue
import time

from ..errors import ExecutionHalt, InvalidJobError
from ..executor import Executor
from ..failure_policy import backoff, error_class, error_message, final_failure, retry_allowed, retry_decision
from ..instrumentation import emit, worker_attributes
from ..interruption import Interruptible
from ..utilities import realtime_milliseconds
from .lease_keeper import LeaseKeeper
from .solid_engine import SolidEngineError

IDLE = 0.02


class Worker:
    """Claim, execute and settle loop for the channels of a backend that is not Redis (SolidEngine). It owns its
    connection.

    Nothing that the engine or the network answers to a correct request ends it.
    """

    def __init__(self, config, backend_name, channels, processor_id=0):
        """``channels``: ``[(name, weight), ...]``"""
        self.config = config
        self.backend = config.build_backend(backend_name)
        self.channels = [name for name, weight in channels for _ in range(weight)]
        self.processor_id = processor_id
        self.executor = Executor(config=config)
        self.leases = LeaseKeeper(self.backend, config.logger)
        self.processed = 0
        self.failed = 0
        self.job = None  # the envelope of the job in progress, None between two jobs
        self._application = Interruptible()
        self._cursor = 0
        self._claim_failures = 0
        self._quiet = False
        self._stopping = False

    def run(self, control):
        try:
            while True:
                self._receive_commands(control)
                if self._stopping:
                    break
                claim = None if self._quiet else self._next_claim()
                if claim is None:
                    time.sleep(0.05 if self._quiet else IDLE)
                    continue
                # Also during a stop: to give it back would cost the job one of its attempts.
                self.job = claim.envelope
                self._perform(claim)
                self.job = None
        finally:
            self.leases.close()
            self.backend.close()
            self.config.close()
        return {"processed": self.processed, "failed": self.failed}

    def interrupt_current(self):
        """Raises ExecutionHalt in the job that is running, if there is one (from a thread of the same interpreter).

        The job is given back to the engine, and the worker ends.
        """
        return self._application.interrupt()

    def _receive_commands(self, control):
        while True:
            try:
                command = control.get_nowait()
            except queue.Empty:
                return
            if command == "quiet":
                self._quiet = True
            elif command == "stop":
                self._stopping = True

    def _next_claim(self):
        """Each channel has its turn, as often as its weight says."""
        try:
            for _ in self.channels:
                channel = self.channels[self._cursor % len(self.channels)]
                self._cursor += 1
                claim = self.backend.claim(channel)
                if claim is not None:
                    self._claim_failures = 0
                    return claim
            self._claim_failures = 0
        except SolidEngineError as error:
            self._claim_failures += 1
            if self._claim_failures % 100 == 1:
                self.config.logger.warning("SolidJobs backend claim failed, retrying: %s: %s",
                                           type(error).__name__, error)
            time.sleep(0.1)
        return None

    def _perform(self, claim):
        envelope = claim.envelope
        attributes = {"reservation_id": str(claim.reservation_id), "attempt": claim.attempt,
                      **worker_attributes(self.processor_id)}
        if envelope is None:
            self._refuse(claim, attributes)
            return
        started = 0.0

        def execute():
            nonlocal started
            started = time.monotonic()
            emit(self.config, "started", envelope, **attributes)
            self.executor.execute(envelope)

        emit(self.config, "reserved", envelope, **attributes)
        self.leases.hold(claim)
        try:
            try:
                self._application.run(execute)
            except ExecutionHalt:
                raise
            except BaseException as error:  # also SystemExit: it ends the job, not the worker
                self.failed += 1
                details = {**attributes, "error_class": error_class(error), "error_message": error_message(error)}
                duration = time.monotonic() - started
                self._application.run(lambda: emit(self.config, "failed", envelope, **details, duration=duration))
                self._handle_failure(claim, error, details)
                return
            self._announce("completed", envelope, **attributes, duration=time.monotonic() - started)
            if self._settle(claim, lambda: self.backend.ack(claim)):
                self.processed += 1
                self._announce("acknowledged", envelope, **attributes)
        except ExecutionHalt:
            self._stopping = True
            if self._settle(claim, lambda: self.backend.retry_job(claim, delay=0)):
                self.config.logger.warning("SolidJobs stopped job %s with this server; the engine delivers it again, "
                                           "unless that was its last attempt", claim.id)
        finally:
            self.leases.release()

    def _handle_failure(self, claim, error, details):
        """Mirrors FailurePolicy. The engine cannot store a changed job: its attempts count as the failures, and
        ``retry_within`` starts when the job is created."""
        envelope, attempt, application = claim.envelope, claim.attempt, self._application.run
        if retry_allowed(self.config, envelope, attempt, envelope.get("created_ms") or realtime_milliseconds()):
            decision = retry_decision(self.config, envelope, attempt, error, application)
            if decision not in ("drop", "archive"):
                delay = decision if decision is not None else backoff(self.config, attempt)
                if self._settle(claim, lambda: self.backend.retry_job(claim, delay=delay)):
                    self._announce("retry_scheduled", envelope, **details)
                return
        else:
            final_failure(self.config, envelope, error, application)
        if self._settle(claim, lambda: self.backend.fail_job(claim)):
            self._announce("dead", envelope, **details)

    def _refuse(self, claim, attributes):
        """A job of another program: its payload is not one of ours."""
        self.failed += 1
        error = InvalidJobError("its payload is not a SolidJobs envelope")
        self.config.logger.error("SolidJobs cannot run job %s: %s; the engine keeps it as dead", claim.id, error)
        if self._settle(claim, lambda: self.backend.fail_job(claim)):
            self._announce("dead", {"id": claim.id}, **attributes, error_class=error_class(error),
                           error_message=str(error))

    def _announce(self, event, envelope, **attributes):
        if not self._application.announce(self.config, event, envelope, **attributes):
            self._stopping = True

    def _settle(self, claim, write):
        """Returns True when the engine has confirmed it. Otherwise the lease expires, and the job is delivered again."""
        self.leases.release()
        try:
            write()
            return True
        except SolidEngineError as error:
            if error.code == "stale_reservation":
                self.config.logger.warning("Claim fencing rejected stale settlement: %s", claim.id)
            else:
                self.config.logger.warning("SolidJobs settlement failed, job %s will be delivered again: %s: %s",
                                           claim.id, type(error).__name__, error)
            return False
