"""Client side of the Unix-socket protocol spoken by solid_redis_gateway.rb.

Python never speaks RESP: commands go out as JSON lines to the Ruby sidecar,
which executes them through the ``solid-redis`` gem. Each thread owns one
socket (and therefore one Redis connection inside the sidecar).
"""

import base64
import json
import os
import socket
import threading
import weakref

from .errors import RedisCommandError, RedisConnectionError, RedisProtocolError
from .utilities import is_silent

_ERRORS = {"ConnectionError": RedisConnectionError, "TimeoutError": RedisConnectionError,
           "FailoverError": RedisConnectionError, "CheckoutTimeoutError": RedisConnectionError,
           "ProtocolError": RedisProtocolError}
MAX_LINE_BYTES = 64 * 1024 * 1024  # the limit of the sidecar


def _argument(value):
    if isinstance(value, bool):
        raise TypeError("Redis arguments cannot be booleans")
    if isinstance(value, (bytes, bytearray)):
        try:
            return bytes(value).decode("utf-8")
        except UnicodeDecodeError:  # JSON only carries text
            return {"base64": base64.b64encode(value).decode("ascii")}
    return repr(value) if isinstance(value, float) else str(value)


def _command(command):
    if not command:
        raise ValueError("empty Redis command")
    return [_argument(part) for part in command]


def _from_exact(value):
    if isinstance(value, list):
        return [_from_exact(item) for item in value]
    if isinstance(value, dict) and "base64" in value:
        return base64.b64decode(value["base64"])
    return value


class _Connection:
    """One socket, for one request at a time. It is only used again once its last request has got its complete reply."""

    def __init__(self, path, timeout):
        self.pid = os.getpid()
        self.timeout = timeout
        self.idle = self.sent = False
        self.socket = None
        self.socket = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.socket.settimeout(timeout)
        self.socket.connect(path)
        self.idle = True

    def usable(self):
        """Only in the process that has opened it, and when there is nothing to read."""
        return self.idle and self.pid == os.getpid() and is_silent(self.socket, self.timeout)

    def request(self, line):
        self.idle = self.sent = False
        self.socket.sendall(line)
        self.sent = True  # the sidecar ignores a line that it did not receive completely
        reply = json.loads(self._read_line())
        self.idle = True
        return reply

    def _read_line(self):
        chunks = []
        while True:
            chunk = self.socket.recv(65_536)
            if not chunk:
                raise ConnectionError("gateway closed the connection")
            chunks.append(chunk)
            end = chunk.find(b"\n")
            if end >= 0:
                if end + 1 < len(chunk):
                    raise ConnectionError("unexpected reply of the gateway")
                return b"".join(chunks)

    def close(self):
        if self.socket is not None:
            self.socket.close()

    __del__ = close  # its thread has ended, or it was never opened


class Pipeline:
    def __init__(self):
        self.commands = []
        self.results = []

    def call(self, *command):
        self.commands.append(_command(command))

    def idempotent_call(self, *command):
        """See ``GatewayPool.idempotent_call``. The pipeline is only sent again if all its commands may be."""
        name, *arguments = _command(command)
        self.commands.append({"command": name, "args": arguments, "idempotent": True})


class _PipelineContext:
    def __init__(self, pool, exact):
        self.pool = pool
        self.exact = exact
        self.pipeline = Pipeline()

    def __enter__(self):
        return self.pipeline

    def __exit__(self, exc_type, exc, traceback):
        if exc_type is None and self.pipeline.commands:
            self.pipeline.results = self.pool._send({"pipeline": self.pipeline.commands}, self.exact)
        return False


class GatewayPool:
    """Thread-safe: one gateway connection per calling thread."""

    def __init__(self, socket_path, timeout=30.0, reopen=None):
        """``reopen() -> socket path``: for a process that has to start its own sidecar again when it has died."""
        self.socket_path = socket_path
        self.timeout = timeout
        self._reopen = reopen
        self._local = threading.local()
        self._lock = threading.Lock()
        self._connections = weakref.WeakSet()  # each one belongs to its thread, and ends with it
        self._closed = False

    def call(self, *command):
        return self.execute(command)

    def idempotent_call(self, *command):
        """A command that may run twice: it is sent again when its reply is lost."""
        return self.execute(command, idempotent=True)

    def execute(self, command, idempotent=False, exact=False):
        """``exact``: the strings of the reply that are not valid UTF-8 come back as bytes, instead of losing their
        bad bytes."""
        name, *arguments = _command(command)
        payload = {"command": name, "args": arguments}
        if idempotent:
            payload["idempotent"] = True
        return self._send(payload, exact)

    def pipelined(self, exact=False):
        return _PipelineContext(self, exact)

    def close(self):
        with self._lock:
            self._closed = True
            connections = list(self._connections)
            self._connections.clear()
        for connection in connections:
            connection.close()
        self._local = threading.local()

    def _connection(self):
        connection = getattr(self._local, "connection", None)
        if connection is not None:
            if connection.usable():
                return connection
            self._discard(connection)
        if self._closed:
            raise RedisConnectionError("Redis pool is closed")
        try:
            connection = self._open()
        except OSError as error:
            raise RedisConnectionError(f"cannot reach gateway at {self.socket_path}: {error}") from error
        self._local.connection = connection
        with self._lock:
            self._connections.add(connection)
        return connection

    def _open(self):
        try:
            return _Connection(self.socket_path, self.timeout)
        except OSError:
            if self._reopen is None:
                raise
        self.socket_path = self._reopen()
        return _Connection(self.socket_path, self.timeout)

    def _discard(self, connection):
        self._local.connection = None
        with self._lock:
            self._connections.discard(connection)
        connection.close()

    def _send(self, payload, exact=False):
        if exact:
            payload["exact"] = True
        line = json.dumps(payload, separators=(",", ":")).encode("ascii") + b"\n"
        if len(line) > MAX_LINE_BYTES:
            raise RedisCommandError(f"the request is larger than {MAX_LINE_BYTES} bytes")
        connection = self._connection()
        try:
            reply = connection.request(line)
        except (OSError, ValueError) as error:
            self._discard(connection)
            raise RedisConnectionError(f"gateway request failed: {error}", outcome_unknown=connection.sent) from error
        except BaseException:
            self._discard(connection)
            raise
        if reply.get("status") == "OK":
            return _from_exact(reply.get("data")) if exact else reply.get("data")
        error = reply.get("error") or {}
        raise _ERRORS.get(error.get("class"), RedisCommandError)(
            error.get("message", "unknown gateway error"), outcome_unknown=bool(error.get("outcome_unknown")))
