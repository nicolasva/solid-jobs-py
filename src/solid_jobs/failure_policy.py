import json
import math
import random
import time

from . import keyspace, publication_barrier
from .errors import ExecutionHalt
from .instrumentation import emit
from .utilities import constantize, dump_json, readable_text, realtime_milliseconds

# What FailurePolicy writes into the job.
OUTCOME = ("channel", "exception_message", "exception_type", "first_failed_ms", "last_failed_ms", "failure_count")


def error_class(error):
    return type(error).__qualname__


def error_message(error):
    """It is stored in the job, and its text belongs to the application."""
    try:
        return readable_text(error)
    except Exception:
        return "(its message cannot be read)"


def _directly(work):
    return work()


def _resolve_task(payload, application):
    try:
        return application(lambda: constantize(payload["task"]))
    except ExecutionHalt:
        raise
    except BaseException:  # whatever its module raises
        return None


def _call_task(config, payload, name, application, *arguments):
    """The code of the application cannot end the decision: the job would run again, or never be stored."""
    callback = getattr(_resolve_task(payload, application), name, None)
    if callback is None:
        return None
    try:
        return application(lambda: callback(*arguments))
    except ExecutionHalt:
        raise
    except BaseException as error:
        config.logger.error("SolidJobs: %s of %s failed for job %s: %s: %s", name, payload.get("task"),
                            payload.get("id"), error_class(error), error_message(error))
        return None


def retry_decision(config, payload, failure_count, error, application=_directly):
    """The delay in seconds, ``"drop"`` or ``"archive"`` if the task decides, otherwise None."""
    value = _call_task(config, payload, "retry_delay", application, failure_count, error, payload)
    if isinstance(value, str) and value in ("drop", "archive"):
        return value
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    try:
        delay = float(value)
    except OverflowError:
        delay = math.inf
    if math.isfinite(delay):
        return delay
    # Redis refuses NaN, and an infinite delay never ends.
    config.logger.warning("SolidJobs: %s returned the retry delay %s; the default delay is used",
                          payload.get("task"), delay)
    return None


def final_failure(config, payload, error, application=_directly):
    _call_task(config, payload, "after_final_failure", application, payload, error)


def backoff(config, failure_count):
    try:
        growth = 2.0 ** (failure_count - 1)
    except OverflowError:
        growth = math.inf
    ceiling = min(float(config.retry_base_delay) * growth, float(config.retry_max_delay))
    return ceiling / 2 + random.random() * ceiling / 2


def failures_before(payload):
    """What another program has written, and that is no number, counts as zero."""
    try:
        return int(payload.get("failure_count") or 0)
    except (TypeError, ValueError, OverflowError):
        return 0


def retry_allowed(config, payload, failure_count, since_ms):
    try:
        if payload.get("retry_within") is not None:
            return time.time() - float(since_ms) / 1_000 < float(payload["retry_within"])
        return failure_count <= int(payload.get("max_failures") or 0)
    except (TypeError, ValueError, OverflowError) as error:  # another program has written them
        config.logger.warning("SolidJobs cannot read the retry options of job %s, it is not retried: %s",
                              payload.get("id"), error)
        return False


class FailurePolicy:
    """Decides retry / drop / archive for a failed envelope. Returns the next attempt time or None.

    ``settle(write)`` repeats the write until Redis has confirmed it. The write is the same each time, so the job is
    stored once, and the callbacks of the task are not called again. ``application(work)`` runs the code of the
    application, see ``Interruptible``. ``stored`` is the JSON of the job.
    """

    def __init__(self, config, payload, error, telemetry_attributes=None, settle=_directly, application=_directly,
                 stored=None):
        self.config = config
        self.payload = payload
        self.error = error
        self.telemetry = telemetry_attributes or {}
        self.settle = settle
        self.application = application
        self.stored = stored

    @classmethod
    def call(cls, **kwargs):
        return cls(**kwargs).run()

    def run(self):
        payload = dict(self.payload)
        now = time.time()
        now_ms = realtime_milliseconds()
        failure_count = failures_before(payload) + 1
        payload["exception_message"] = error_message(self.error)
        payload["exception_type"] = error_class(self.error)
        payload.setdefault("first_failed_ms", now_ms)
        payload["last_failed_ms"] = now_ms
        payload["failure_count"] = failure_count
        if payload.get("retry_channel"):
            payload["channel"] = payload["retry_channel"]

        if retry_allowed(self.config, payload, failure_count, payload["first_failed_ms"]):
            decision = retry_decision(self.config, payload, failure_count, self.error, self.application)
            if decision == "drop":
                self._emit("dead", payload)
                return None
            if decision == "archive":
                return self._archive(payload, now)
            next_attempt = now + (decision if decision is not None else backoff(self.config, failure_count))
            member = self._member(payload)
            self.settle(lambda: self.config.redis_pool.idempotent_call("ZADD", keyspace.RETRIES, next_attempt, member))
            self._emit("retry_scheduled", payload)
            self.config.logger.info("retry scheduled for %s", payload.get("id"))
            return next_attempt

        final_failure(self.config, payload, self.error, self.application)
        self._archive(payload, now)
        self.config.logger.info("task discarded: %s", payload.get("id"))
        return None

    def _member(self, payload):
        """The code of the application can have put something into the job that JSON does not know, or that is nested too
        deeply. The job is then stored as it was published."""
        try:
            return dump_json(payload)
        except (TypeError, ValueError, RecursionError):
            if self.stored is None:
                raise
            published = publication_barrier.strip(json.loads(self.stored))
            return dump_json({**published, **{key: payload[key] for key in OUTCOME if key in payload}})

    def _archive(self, payload, timestamp):
        member = self._member(payload)

        def write():
            with self.config.redis_pool.pipelined() as pipeline:
                pipeline.idempotent_call("ZADD", keyspace.DISCARDED, timestamp, member)
                pipeline.idempotent_call("ZREMRANGEBYSCORE", keyspace.DISCARDED, "-inf",
                                         timestamp - self.config.discarded_retention)
                pipeline.idempotent_call("ZREMRANGEBYRANK", keyspace.DISCARDED, 0,
                                         -(self.config.discarded_limit + 1))
            return pipeline.results

        results = self.settle(write)
        self._emit("dead", payload)
        return results

    def _emit(self, event, payload):
        self.application(lambda: emit(
            self.config, event, payload, **self.telemetry, error_class=error_class(self.error),
            error_message=error_message(self.error)))
