import json
import queue
import time

from .claim import Claim
from .errors import Error, ExecutionHalt, RedisError
from .executor import Executor
from .failure_policy import FailurePolicy, error_class, error_message
from .instrumentation import emit, worker_attributes
from .interruption import Interruptible


class _Unsettled(Error):
    """An engine that has to end leaves a claim that Redis did not let it settle."""


class Engine:
    """One executor loop: claim, execute, acknowledge. Runs in a worker (sub)interpreter thread.

    Nothing that Redis or the network answers to a correct call ends it.
    """

    def __init__(self, config, identity=None, processor_id=None, heartbeat=None):
        self.config = config
        self.claims = Claim(config, identity=identity, processor_id=processor_id)
        self.executor = Executor(config=config)
        self.identity = identity
        self.processor_id = processor_id
        self.heartbeat = heartbeat
        self.job = None  # the envelope of the job in progress, None between two jobs
        self._application = Interruptible()
        self._control = None
        self._quiet = False
        self._stopping = False
        self._halted = False
        self._ack_failures = 0

    def run(self, control):
        self._control = control
        processed = failed = 0
        try:
            while not self._halted:
                self._receive_commands()
                if self._stopping:
                    break
                if self._quiet:
                    self._flush_ack()
                    time.sleep(0.05)
                    continue
                claim = self._retrieve()
                if claim is None:
                    continue
                self._receive_commands()
                if self._stopping or self._quiet:
                    self._requeue(claim)
                    continue
                self.job = claim.envelope
                succeeded, failures = self._process(claim)
                self.job = None
                processed += succeeded
                failed += failures
        finally:
            self._flush_ack()
            self._send("stats", processed, failed)
            self.config.close()
        return {"processed": processed, "failed": failed}

    def interrupt_current(self):
        """Raises ExecutionHalt in the job that is running, if there is one (from a thread of the same interpreter).

        The job goes back to its channel, and the engine ends.
        """
        return self._application.interrupt()

    def _process(self, claim):
        """Returns (processed, failed) deltas."""
        envelope = claim.envelope
        attributes = self._telemetry_attributes(claim)
        started = 0.0

        def execute():
            nonlocal started
            started = time.monotonic()
            emit(self.config, "started", envelope, **attributes)
            self.executor.execute(envelope)

        self._register_work(claim, envelope)
        try:
            try:
                self._application.run(execute)
            except ExecutionHalt:
                raise
            except BaseException as error:  # also SystemExit: it ends the job, not the worker
                self._record_failure(claim, error, attributes, time.monotonic() - started)
                self._complete(claim)
                return 0, 1
            self._announce("completed", envelope, **attributes, duration=time.monotonic() - started)
            return (1 if self._complete(claim) else 0), 0
        except ExecutionHalt:
            self._halted = True
            self._requeue(claim)
        except _Unsettled:
            pass  # reported by _settle; the claim stays for Recovery
        finally:
            self._clear_work()
        return 0, 0

    def _record_failure(self, claim, error, attributes, duration):
        """Stores the retry or the discarded job.

        An interruption gives the job back as long as nothing is written. Afterwards the job must not go back to its
        channel as well: its claim is completed.
        """
        written = False

        def settle(write):
            nonlocal written
            result = self._settle(claim, write)
            written = True
            return result

        try:
            self._application.run(lambda: emit(
                self.config, "failed", claim.envelope, **attributes, duration=duration,
                error_class=error_class(error), error_message=error_message(error)))
            FailurePolicy.call(config=self.config, payload=claim.envelope, error=error, stored=claim.payload,
                               telemetry_attributes=attributes, settle=settle, application=self._application.run)
        except ExecutionHalt:
            if not written:
                raise
            self._halted = True

    def _announce(self, event, envelope, **attributes):
        if not self._application.announce(self.config, event, envelope, **attributes):
            self._halted = True

    def _complete(self, claim):
        try:
            self.claims.defer_ack(claim, lambda acknowledged: self._acknowledged(claim, acknowledged))
        except RedisError as error:
            self._report_unsettled(claim, error)
            return False
        return True

    def _flush_ack(self):
        """Sends the acknowledgement that waits for a next reservation. One that Redis does not confirm stays pending:
        it is sent again, and no other job is reserved meanwhile."""
        if self.claims.pending is None:
            return
        claim, _ = self.claims.pending
        try:
            self.claims.flush()
            self._ack_failures = 0
        except RedisError as error:
            self._ack_failures += 1
            if self._ending() or self._ack_failures % 100 == 1:
                self._report_unsettled(claim, error)

    def _settle(self, claim, write):
        """Repeats the write that ends a claim until Redis has confirmed it, and returns its result.

        The job does not run again meanwhile, and the engine takes no other one. Only for writes that are safe to repeat.
        """
        failures = 0
        while True:
            try:
                return write()
            except RedisError as error:
                failures += 1
                self._receive_commands()
                if self._ending() or failures % 100 == 1:
                    self._report_unsettled(claim, error)
                if self._ending():
                    raise _Unsettled from None
                time.sleep(0.1)

    def _ending(self):
        return self._stopping or self._halted

    def _report_unsettled(self, claim, error):
        if not self._ending():
            consequence = "trying again, the job does not run again meanwhile"
        elif claim.claimed_key:
            consequence = "this engine stops, and Recovery gives the job back once this node is gone"
        else:
            consequence = "this engine stops, and the job may be lost (reliable_fetch is false)"
        self.config.logger.warning("SolidJobs could not settle job %s: %s: %s; %s", claim.id, type(error).__name__,
                                   error, consequence)

    def _acknowledged(self, claim, acknowledged):
        if not acknowledged:
            self.config.logger.warning("Claim fencing rejected stale completion: %s", claim.claim_token)
            self._withdraw_crash(claim)
            return
        self._announce("acknowledged", claim.envelope, **self._telemetry_attributes(claim))

    def _requeue(self, claim):
        try:
            # Without reliable fetch, Redis knows nothing of the claim: a second RPUSH could store the job twice.
            requeued = self._settle(claim, claim.requeue) if claim.claimed_key else claim.requeue()
            if not requeued:
                self.config.logger.warning("Claim fencing rejected stale requeue: %s", claim.claim_token)
                self._withdraw_crash(claim)
        except _Unsettled:
            pass
        except RedisError as error:
            self.config.logger.error(
                "SolidJobs could not give job %s back to channel %s: %s: %s; it may be lost (reliable_fetch is false)",
                claim.id, claim.channel, type(error).__name__, error)

    @staticmethod
    def _withdraw_crash(claim):
        try:
            claim.withdraw_crash()
        except RedisError:
            pass  # it counts then, for some days: see recovery.py

    def _retrieve(self):
        try:
            return self.claims.next()
        except RedisError as error:
            self.claims.connection_failed()
            self.config.logger.warning("Redis claim failed, retrying: %s: %s", type(error).__name__, error)
            time.sleep(0.1)
            return None

    def _register_work(self, claim, envelope):
        if self.identity is None:
            return
        work = json.dumps({
            "job_id": envelope.get("id"), "channel": claim.channel, "envelope": envelope,
            "started_at": time.time(), "claim_token": claim.claim_token, "attempt": claim.attempt,
        })
        self._send("work", self.processor_id, work, envelope.get("id"))

    def _clear_work(self):
        if self.identity is not None:
            self._send("done", self.processor_id)

    def _send(self, *message):
        if self.heartbeat is not None:
            try:
                self.heartbeat.put(message)
            except Exception as error:  # a dead heartbeat must never kill the executor
                self.config.logger.debug("heartbeat message dropped: %s", error)

    def _receive_commands(self):
        while True:
            try:
                command = self._control.get_nowait()
            except queue.Empty:
                return
            if command == "quiet":
                self._quiet = True
            elif command == "stop":
                self._stopping = True

    def _telemetry_attributes(self, claim):
        return {"reservation_id": claim.claim_token, "attempt": claim.attempt,
                **worker_attributes(self.processor_id)}
