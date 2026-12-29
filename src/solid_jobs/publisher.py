import json
import secrets
import uuid

from . import keyspace, lab, publication_barrier, settings
from .backends.redis import Redis
from .errors import InvalidArgumentError, InvalidJobError, RedisError, RedisProtocolError
from .instrumentation import emit
from .utilities import class_path, dump_json, realtime_milliseconds, stringify_keys

DEFAULT_CHUNK_SIZE = 1_000
PLANNED_CHUNK_SIZE = 100
# The scripts of Redis read 1000 levels, of which the job and its list of arguments are two. A deeper job would be lost
# when a worker takes it.
MAX_NESTING = 998


class Publication:
    """The context of the publish interceptors."""

    def __init__(self, config, envelope):
        self._config = config
        self.task = envelope["task"]
        self.envelope = envelope

    @property
    def redis_pool(self):
        """Opened when it is read: with SolidEngine alone, there may be no Redis."""
        return self._config.redis_pool


def _chunks(items, size):
    items = list(items)
    for start in range(0, len(items), size):
        yield start, items[start:start + size]


def _group_by(items, key_of):
    groups = {}
    for item in items:
        groups.setdefault(key_of(item), []).append(item)
    return groups


def _is_count(reply, least=0):
    return isinstance(reply, int) and not isinstance(reply, bool) and reply >= least


def _confirm_replies(replies, expected):
    """A publication is only acknowledged by replies that fit its commands. Any other one would belong to another
    request, and says nothing about this one. The replies are not quoted: they may be the data of someone else."""
    if isinstance(replies, list) and len(replies) == len(expected) and all(
            reply == "OK" if fits == "OK" else _is_count(reply, fits) for reply, fits in zip(replies, expected)):
        return
    raise RedisProtocolError("Redis did not confirm the publication: its replies do not fit the commands",
                             outcome_unknown=True)


class Publisher:
    def __init__(self, config=None):
        self.config = config or settings.config()

    def publish(self, envelope):
        normalized = self._normalize(envelope)
        normalized = self._intercept(normalized)
        if not normalized:
            return None
        self._validate_arguments(normalized["arguments"])
        stored = self.persist([normalized])
        self.emit_persisted([normalized], stored)
        return normalized["id"]

    def publish_many(self, envelope):
        if not isinstance(envelope, dict):
            raise InvalidJobError("Task envelope must be a dict")
        source = stringify_keys(envelope)
        argument_sets = source.pop("arguments", None)
        if argument_sets is None or isinstance(argument_sets, (str, bytes, dict)):
            raise InvalidJobError("Task 'arguments' must be a list or iterable of argument lists")
        argument_sets = list(argument_sets)
        run_times = source.pop("run_at", None)
        if not (run_times is None or isinstance(run_times, (int, float, list, tuple))):
            raise InvalidJobError("Task 'run_at' must be a number or a list")
        if isinstance(run_times, (list, tuple)) and len(run_times) != len(argument_sets):
            raise InvalidJobError("Task 'run_at' list must match the number of argument sets")
        chunk_size = int(source.pop("chunk_size", None) or
                         (PLANNED_CHUNK_SIZE if run_times is not None else DEFAULT_CHUNK_SIZE))
        if chunk_size <= 0:
            raise ValueError("chunk_size must be positive")
        explicit_id = source.pop("id", None)
        if explicit_id and len(argument_sets) > 1:
            raise InvalidJobError("An explicit id is only valid for a single task")

        template = self._normalize({**source, "arguments": []})
        template.pop("id", None)
        ids = []
        for offset, chunk in _chunks(argument_sets, chunk_size):
            envelopes = []
            for index, arguments in enumerate(chunk):
                if not isinstance(arguments, (list, tuple)):
                    raise InvalidJobError("Each task's arguments must be a list")
                item = {**template, "arguments": list(arguments), "id": explicit_id or str(uuid.uuid4())}
                if run_times is not None:
                    item["run_at"] = run_times[offset + index] if isinstance(run_times, (list, tuple)) \
                        else run_times
                intercepted = self._intercept(item)
                if intercepted:
                    self._validate_arguments(intercepted["arguments"])
                    envelopes.append(intercepted)
                    ids.append(intercepted["id"])
                else:
                    ids.append(None)
            stored = self.persist(envelopes)
            self.emit_persisted(envelopes, stored)
        return ids

    def persist(self, envelopes):
        """Stores the jobs. Returns the barriers that keep them from starting before their events are out, as
        ``(configuration, barriers)`` for each Redis."""
        if not envelopes:
            return []
        current = lab.mode()
        if current == "capture":
            for envelope in envelopes:
                lab.captured_for(envelope["task"]).append(envelope)
            return []
        if current == "execute":
            for envelope in envelopes:
                lab.execute(envelope)
            return []

        if not self.config.routed():
            return [(self.config, self.persist_redis(envelopes))]

        stored = []
        for name, group in _group_by(envelopes, lambda e: self.config.backend_name_for(e["channel"])).items():
            adapter = self.config.backend_adapter(name)
            if isinstance(adapter, Redis):
                stored.append((adapter.config, self.persist_redis(group, adapter.config)))
            else:
                queued_ms = realtime_milliseconds()
                for envelope in group:
                    envelope["queued_ms"] = queued_ms
                adapter.enqueue_many(group)
        return stored

    def persist_redis(self, envelopes, config=None):
        if not envelopes:
            return []
        planned = [e for e in envelopes if e.get("run_at") is not None]
        ready = [e for e in envelopes if e.get("run_at") is None]
        expected = []  # "OK", or the least number that the reply must have
        with (config or self.config).redis_pool.pipelined() as pipeline:
            for envelope in planned:
                score = envelope.pop("run_at")
                pipeline.call("ZADD", keyspace.PLANNED, score, dump_json(envelope))
                expected.append(0)
            barriers = self._persist_ready(pipeline, ready, expected)
        _confirm_replies(pipeline.results, expected)
        return barriers

    def promotion_candidate(self, raw):
        """Returns ``(envelope, None)`` for a member of PLANNED or RETRIES that can be promoted, or ``(None, reason)``
        with a fixed reason code. Parser messages are not returned because they can quote the job."""
        text = raw.decode("utf-8", "replace") if isinstance(raw, bytes) else raw
        try:
            original = json.loads(text)
        except (ValueError, RecursionError):
            return None, "invalid_json"
        if not isinstance(original, dict):
            return None, "not_an_object"
        if not (isinstance(original.get("task"), str) and original["task"]):
            return None, "invalid_task"
        if not isinstance(original.get("arguments"), list):
            return None, "invalid_arguments"
        if isinstance(raw, bytes):  # it is not valid UTF-8
            return None, "unencodable"
        try:
            dump_json(original)
        except InvalidArgumentError:
            return None, "unencodable"
        try:
            return self.promotion_envelope(original), None
        except (InvalidJobError, RecursionError):  # nested almost as deeply as Redis can read: it would hold the others
            return None, "invalid_envelope"

    def promotion_envelope(self, envelope):
        """The envelope of a stored due job, normalized like a new publication but without publish interceptors: they ran
        when the job was first published."""
        normalized = self._normalize(envelope)
        normalized.pop("run_at", None)
        self._validate_arguments(normalized["arguments"])
        return normalized

    def republish(self, envelope):
        """Publishes a stored job through the current routing, without publish interceptors (``HeldTask.requeue``)."""
        normalized = self.promotion_envelope(envelope)
        stored = self.persist([normalized])
        self.emit_persisted([normalized], stored)
        return normalized["id"]

    def emit_persisted(self, envelopes, stored):
        for envelope in envelopes:
            emit(self.config, "enqueued", envelope)
            emit(self.config, "journaled", envelope)
        self.release_publications(stored)

    def _normalize(self, envelope):
        if not isinstance(envelope, dict):
            raise InvalidJobError("Task envelope must be a dict")
        item = {**self.config.default_task_options, **stringify_keys(envelope)}
        task, arguments = item.get("task"), item.get("arguments")
        if not (isinstance(task, type) or (isinstance(task, str) and task)):
            raise InvalidJobError("Task envelope requires a non-empty task")
        if not isinstance(arguments, (list, tuple)):
            raise InvalidJobError("Task arguments must be a list")
        item["arguments"] = list(arguments)
        if isinstance(task, type):
            item["task"] = class_path(task)
        item["channel"] = str(item["channel"])
        item.setdefault("id", None)
        item["id"] = item["id"] or str(uuid.uuid4())
        item.setdefault("created_ms", realtime_milliseconds())
        return item

    def _intercept(self, envelope):
        return self.config.publish_interceptors.call(Publication(self.config, envelope), lambda: envelope)

    def _persist_ready(self, pipeline, envelopes, expected):
        barriers = []
        for channel, group in _group_by(envelopes, lambda e: e["channel"]).items():
            pipeline.call("SADD", keyspace.CHANNELS, channel)
            expected.append(0)
            queued_ms = realtime_milliseconds()
            encoded = []
            for envelope in group:
                envelope["queued_ms"] = queued_ms
                envelope[publication_barrier.FIELD] = secrets.token_hex(16)
                encoded.append(dump_json(envelope))
                barrier = publication_barrier.prepare(publication=envelope[publication_barrier.FIELD])
                publication_barrier.mark(pipeline, barrier)
                expected.append("OK")
                barriers.append(barrier)
            pipeline.call("LPUSH", keyspace.channel(channel), *encoded)
            expected.append(len(encoded))
        return barriers

    def release_publications(self, stored):
        """The jobs are published by then: an error would make the caller publish them again."""
        for config, barriers in stored:
            if not barriers:
                continue
            try:
                publication_barrier.release(config.redis_pool, barriers)
            except RedisError as error:
                self.config.logger.warning(
                    "SolidJobs publication barrier release failed; waiting for expiry: %s: %s",
                    type(error).__name__, error)

    def _validate_arguments(self, arguments):
        invalid = self._invalid_json_value(arguments)
        if invalid is _VALID:
            return
        message = ("Task arguments must contain JSON-native values with string dict keys; "
                   f"found {invalid!r}")
        policy = self.config.on_complex_arguments
        if policy == "raise":
            raise InvalidArgumentError(message)
        if policy == "warn":
            self.config.logger.warning(message)

    def _invalid_json_value(self, value, depth=0):
        if value is None or isinstance(value, (bool, str, int, float)):
            return _VALID
        if depth > MAX_NESTING:
            raise InvalidArgumentError("Task arguments are nested too deeply")
        if isinstance(value, (list, tuple)):
            for nested in value:
                invalid = self._invalid_json_value(nested, depth + 1)
                if invalid is not _VALID:
                    return invalid
            return _VALID
        if isinstance(value, dict):
            for key, nested in value.items():
                if not isinstance(key, str):
                    return key
                invalid = self._invalid_json_value(nested, depth + 1)
                if invalid is not _VALID:
                    return invalid
            return _VALID
        return value


_VALID = object()
