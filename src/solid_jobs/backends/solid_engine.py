"""Native client and backend adapter for the SolidEngine storage engine
(binary protocol v1 over Unix sockets or TCP).

    config.backend = "solid_engine"
    config.url = "unix:///var/run/solidengine.sock"
"""
import json
import math
import os
import socket
import struct
import threading
import time
import uuid
import zlib
from dataclasses import dataclass, field
from urllib.parse import unquote, urlparse

from ..errors import ConfigurationError, Error
from ..utilities import dump_json, is_silent
from .base import Base

MAGIC = 0x474E4553
VERSION = 1
HEADER = struct.Struct("<IBBHQI")
RESPONSE_BIT = 0x80
ERROR = 0xFF
DELAY_FROM_POLICY = 0xFFFF_FFFF_FFFF_FFFF
MAX_DELAY = 2 ** 53 - 1
MASK64 = 0xFFFF_FFFF_FFFF_FFFF

PING, PUSH_JOB, CLAIM_NEXT_JOB, ACK_JOB, NACK_JOB = 1, 2, 3, 4, 5
EXTEND_LEASE, GET_JOB, CANCEL_JOB, WAIT_FOR_JOB, GET_QUEUE_STATS = 6, 7, 8, 9, 10
READS = (PING, GET_JOB, GET_QUEUE_STATS)

ERROR_CODES = {
    1: "bad_request", 2: "not_found", 3: "stale_reservation", 4: "invalid_state",
    5: "overloaded", 6: "payload_too_large", 7: "internal", 8: "shutting_down",
}
JOB_STATES = ("ready", "claimed", "completed", "scheduled", "dead", "cancelled")
STATS_FIELDS = (
    "ready", "claimed", "scheduled", "completed", "dead", "cancelled",
    "pushed", "claims", "acks", "nacks", "lease_expirations",
)


class SolidEngineError(Error):
    """The engine has answered with an error; ``code`` is one of ERROR_CODES."""

    outcome_unknown = False

    def __init__(self, code, message):
        super().__init__(f"{code}: {message}")
        self.code = code


class SolidEngineConnectionError(SolidEngineError):
    """No complete reply came. ``outcome_unknown`` is true when the engine may have done what was asked."""

    def __init__(self, message, outcome_unknown=False):
        super().__init__("connection_lost", message)
        self.outcome_unknown = outcome_unknown


@dataclass
class Lease:
    """A reserved job, with the tokens that ``ack``, ``nack`` and ``extend_lease`` need.

    ``envelope`` is None when the payload is not one of ours: it belongs to whoever has pushed the job.
    """

    job_id: int
    reservation_id: int
    fencing_token: int
    lease_deadline: int
    attempts: int
    payload: bytes
    envelope: dict | None = field(default_factory=dict)

    @property
    def id(self):
        return (self.envelope or {}).get("id") or SolidEngine.int_to_uuid(self.job_id)

    @property
    def channel(self):
        return (self.envelope or {}).get("channel")

    @property
    def attempt(self):
        return self.attempts


def _envelope(payload):
    try:
        envelope = json.loads(payload)
    except (ValueError, RecursionError):
        return None
    return envelope if isinstance(envelope, dict) else None


def _milliseconds(seconds):
    """A delay in seconds as the engine wants it: never negative, which the engine would take for centuries."""
    if math.isnan(seconds):
        raise ValueError(f"invalid delay: {seconds}")
    return math.ceil(min(max(0, seconds * 1000), MAX_DELAY))


def _u128(value):
    return struct.pack("<QQ", value & MASK64, value >> 64)


def _bytes(data):
    return struct.pack("<I", len(data)) + data


class _Link:
    """One connection. It is only used again once its last request has got its complete reply: a later request would read
    what belongs to an earlier one."""

    def __init__(self, url, timeout):
        self.timeout = timeout
        self.idle = self.sent = False
        self.request_id = 0
        self.socket = None
        if url.scheme == "unix":
            self.socket = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            self.socket.settimeout(timeout)
            self.socket.connect(unquote(url.path))
        else:
            self.socket = socket.create_connection((url.hostname, url.port), timeout=timeout)
            self.socket.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.idle = True

    def usable(self):
        """Not when there is something to read that nobody has asked for."""
        return self.idle and is_silent(self.socket, self.timeout)

    def exchange(self, msg_type, body, timeout):
        """Returns the type and the body of the reply."""
        self.idle = self.sent = False
        self.request_id += 1
        header = HEADER.pack(MAGIC, VERSION, msg_type, 0, self.request_id, len(body))
        crc = zlib.crc32(body, zlib.crc32(header))
        self.socket.settimeout(timeout)
        self.socket.sendall(header + body + struct.pack("<I", crc))
        self.sent = True
        reply = self._read()
        self.idle = True
        return reply

    def _read(self):
        header = self._read_exact(HEADER.size)
        magic, version, msg_type, _flags, request_id, length = HEADER.unpack(header)
        if magic != MAGIC or version != VERSION:
            raise ValueError("bad frame header")
        body = self._read_exact(length)
        crc = struct.unpack("<I", self._read_exact(4))[0]
        if zlib.crc32(body, zlib.crc32(header)) != crc:
            raise ValueError("checksum mismatch")
        if request_id != self.request_id:
            raise ValueError("unexpected request id")
        return msg_type, body

    def _read_exact(self, count):
        data = bytearray()
        while len(data) < count:
            chunk = self.socket.recv(min(count - len(data), 1 << 20))
            if not chunk:
                raise ConnectionResetError("connection closed")
            data += chunk
        return bytes(data)

    def close(self):
        if self.socket is not None:
            self.socket.close()

    __del__ = close


class SolidEngine(Base):
    """``timeout`` is in seconds, ``lease_ms`` in milliseconds. ``channel_ids`` pins the number of a channel, which is
    otherwise a checksum of its name (two names can have the same one)."""

    capabilities = ("scheduling", "fencing_tokens", "lease_extension", "get_job", "cancel", "deduplication",
                    "crash_recovery", "server_side_retries")

    def __init__(self, url, channel_ids=None, lease_ms=30_000, timeout=5.0):
        if not url:
            raise ConfigurationError("SolidEngine needs a url")
        self.url = urlparse(url)
        if self.url.scheme not in ("unix", "tcp"):
            raise ConfigurationError(f"unsupported SolidEngine url scheme: {self.url.scheme!r}")
        self.channel_ids = {str(k): v for k, v in (channel_ids or {}).items()}
        self.lease_ms = lease_ms
        self.timeout = timeout
        self._begin()

    def _begin(self):
        self._pid = os.getpid()
        self._lock = threading.Lock()
        self._link = None

    def _alone(self):
        """After a fork, a thread of the parent process would hold the lock for ever."""
        if self._pid != os.getpid():
            self._begin()
        return self._lock

    def ping(self):
        self._call(PING)
        return True

    def enqueue(self, envelope, run_at=None, priority=0, max_attempts=0, partition_key=""):
        envelope = dict(envelope)
        job_id = envelope["id"] = envelope.get("id") or str(uuid.uuid4())
        planned = envelope.pop("run_at", None)
        run_at = planned if run_at is None else run_at
        delay_ms = _milliseconds(run_at - time.time()) if run_at else 0
        body = _u128(self.uuid_to_int(job_id))
        body += struct.pack("<HBIQ", self.channel_id(envelope.get("channel", "default")),
                            priority, max_attempts, delay_ms)
        body += _bytes(partition_key.encode()) + _bytes(dump_json(envelope).encode())
        reply = self._call(PUSH_JOB, body)
        return {"id": job_id, "duplicate": reply[16] != 0}

    def schedule(self, envelope, run_at, **options):
        return self.enqueue(envelope, run_at=run_at, **options)

    def enqueue_many(self, envelopes):
        """The engine counts the attempts too: a job whose workers all die does not come back for ever."""
        for envelope in envelopes:
            failures = envelope.get("max_failures")
            bounded = failures is not None and envelope.get("retry_within") is None
            self.enqueue(envelope, max_attempts=int(failures) + 1 if bounded else 0)
        return []

    def claim(self, channel="default", lease_ms=None, wait_ms=0):
        body = struct.pack("<HII", self.channel_id(channel), lease_ms or self.lease_ms, wait_ms)
        reply = self._call(CLAIM_NEXT_JOB, body, read_timeout=wait_ms / 1000 + self.timeout)
        if reply[0] == 0:
            return None
        low, high = struct.unpack_from("<QQ", reply, 1)
        reservation_id, fencing, deadline, attempts, length = struct.unpack_from("<QQQII", reply, 17)
        payload = bytes(reply[49:49 + length])
        return Lease((high << 64) | low, reservation_id, fencing, deadline, attempts,
                     payload, _envelope(payload))

    def ack(self, lease):
        self._call(ACK_JOB, self._reservation(lease))
        return True

    def nack(self, lease, delay=None, fail=False):
        """``delay`` in seconds, None to apply the policy of the engine."""
        if fail:
            flags, delay_ms = 1, 0
        else:
            flags, delay_ms = 0, DELAY_FROM_POLICY if delay is None else _milliseconds(delay)
        self._call(NACK_JOB, self._reservation(lease) + struct.pack("<BQ", flags, delay_ms))
        return True

    def retry_job(self, lease, delay=None):
        return self.nack(lease, delay=delay)

    def fail_job(self, lease):
        return self.nack(lease, fail=True)

    def extend_lease(self, lease, lease_ms=None):
        reply = self._call(EXTEND_LEASE, self._reservation(lease) + struct.pack("<I", lease_ms or self.lease_ms))
        lease.lease_deadline = struct.unpack("<Q", reply)[0]
        return lease.lease_deadline

    def cancel(self, job_id):
        self._call(CANCEL_JOB, _u128(self.uuid_to_int(job_id)))
        return True

    def get_job(self, job_id):
        return self.job(job_id)

    def job(self, job_id):
        reply = self._call(GET_JOB, _u128(self.uuid_to_int(job_id)))
        channel, state, priority, attempts, max_attempts, fencing, deadline, scheduled, created, length = \
            struct.unpack_from("<HBBIIQQQQI", reply, 16)
        return {"channel_id": channel, "state": JOB_STATES[state], "priority": priority,
                "attempts": attempts, "max_attempts": max_attempts, "fencing_token": fencing,
                "lease_deadline": deadline, "scheduled_at": scheduled, "created_at": created,
                "payload_length": length}

    def stats(self, channel=None):
        body = struct.pack("<BH", 1, self.channel_id(channel)) if channel else struct.pack("<BH", 0, 0)
        return dict(zip(STATS_FIELDS, struct.unpack("<11Q", self._call(GET_QUEUE_STATS, body))))

    def close(self):
        with self._alone():
            self._drop()

    def channel_id(self, name):
        name = str(name)
        return self.channel_ids.get(name, zlib.crc32(name.encode()) % 65_535 + 1)

    @staticmethod
    def uuid_to_int(value):
        return uuid.UUID(str(value)).int

    @staticmethod
    def int_to_uuid(value):
        return str(uuid.UUID(int=value))

    def _reservation(self, lease):
        return _u128(lease.job_id) + struct.pack("<QQ", lease.reservation_id, lease.fencing_token)

    def _call(self, msg_type, body=b"", read_timeout=None):
        with self._alone():
            try:
                return self._reply(msg_type, *self._exchange(msg_type, body, read_timeout or self.timeout))
            except SolidEngineError:
                raise
            except BaseException:
                self._drop()
                raise

    def _exchange(self, msg_type, body, timeout, repeated=False):
        """After a lost connection, only a request that reads is sent again."""
        link = self._connected()
        try:
            return link.exchange(msg_type, body, timeout)
        except (ConnectionError, ValueError, OSError) as error:
            self._drop()
            if isinstance(error, ConnectionError) and msg_type in READS and not repeated:
                return self._exchange(msg_type, body, timeout, repeated=True)
            unknown = link.sent and msg_type not in READS
            raise SolidEngineConnectionError(str(error) or type(error).__name__, outcome_unknown=unknown) from error

    def _connected(self):
        if self._link is not None and not self._link.usable():
            self._drop()
        if self._link is None:
            try:
                self._link = _Link(self.url, self.timeout)
            except OSError as error:
                raise SolidEngineConnectionError(f"cannot reach SolidEngine at {self.url.geturl()}: {error}") from error
        return self._link

    def _reply(self, request_type, msg_type, body):
        if msg_type == ERROR:
            code, size = struct.unpack_from("<HI", body)
            raise SolidEngineError(ERROR_CODES.get(code, "internal"), body[6:6 + size].decode(errors="replace"))
        if msg_type != request_type | RESPONSE_BIT:
            self._drop()
            raise SolidEngineConnectionError("unexpected response type", outcome_unknown=request_type not in READS)
        return body

    def _drop(self):
        link, self._link = self._link, None
        if link is not None:
            link.close()
