"""Lifecycle of the Ruby sidecar that embeds the ``solid-redis`` gem."""

import atexit
import os
import select
import shutil
import stat
import subprocess
import tempfile
import threading
import time
from pathlib import Path

from .errors import GatewayError

GATEWAY_SCRIPT = Path(__file__).with_name("solid_redis_gateway.rb")


class Sidecar:
    def __init__(self, redis_url, ruby_command=("ruby",), startup_timeout=15.0):
        self.redis_url = redis_url
        self.ruby_command = tuple(ruby_command)
        self.startup_timeout = startup_timeout
        self.directory = None
        self.socket_path = None
        self.process = None
        self._messages = None

    def start(self):
        """Starts it, or starts it again: the socket path stays the same, so its clients simply reconnect."""
        self._end()
        if self.directory is None:
            # mkdtemp creates the directory 0700, the gateway binds the socket 0600.
            self.directory = tempfile.mkdtemp(prefix="solid_jobs_")
            self.socket_path = os.path.join(self.directory, "ipc.sock")
        self._messages = tempfile.TemporaryFile()  # not a pipe, which would block the sidecar once it is full
        try:
            self.process = subprocess.Popen(
                [*self.ruby_command, str(GATEWAY_SCRIPT), "--socket", self.socket_path,
                 "--redis-url", self.redis_url],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=self._messages, bufsize=0,
            )
        except OSError as error:
            self._end()
            raise GatewayError(f"cannot start Ruby sidecar ({' '.join(self.ruby_command)}): {error}") from error
        if not self._ready():
            raise GatewayError(f"Ruby sidecar failed to start: {self._end().strip() or 'timeout'}")
        mode = stat.S_IMODE(os.stat(self.socket_path).st_mode)
        if mode & 0o077:
            self._end()
            raise GatewayError(f"gateway socket permissions too open: {oct(mode)}")
        return self

    def alive(self):
        return self.process is not None and self.process.poll() is None

    def stop(self):
        self._end()
        if self.directory:
            shutil.rmtree(self.directory, ignore_errors=True)
            self.directory = None

    def _ready(self):
        """Waits for its READY line. Without a thread: a subinterpreter has no daemon threads."""
        deadline = time.monotonic() + self.startup_timeout
        output = self.process.stdout
        events = select.poll()
        events.register(output, select.POLLIN)
        received = b""
        while b"\n" not in received:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not events.poll(remaining * 1000):
                return False
            chunk = output.read(1024)
            if not chunk:
                return False
            received += chunk
        return received.strip() == b"READY"

    def _end(self):
        """Ends the process, and returns what it has written to its error output."""
        process, self.process = self.process, None
        if process is not None:
            try:
                process.stdin.close()
                process.wait(timeout=3)
            except (OSError, subprocess.TimeoutExpired):
                process.kill()
                process.wait()
            process.stdout.close()
        messages, self._messages = self._messages, None
        if messages is None:
            return ""
        with messages:
            messages.seek(0)
            return messages.read().decode("utf-8", "replace")


_managed = {}
_managed_lock = threading.Lock()


def ensure(redis_url, ruby_command=("ruby",)):
    """Return the socket path of a process-wide sidecar for ``redis_url``. One that died is started again."""
    key = (redis_url, tuple(ruby_command))
    with _managed_lock:
        sidecar = _managed.get(key)
        if sidecar is None:
            sidecar = Sidecar(redis_url, ruby_command)
            try:
                sidecar.start()
            except BaseException:
                sidecar.stop()
                raise
            _managed[key] = sidecar
        elif not sidecar.alive():
            sidecar.start()
        return sidecar.socket_path


def revive():
    """Starts the sidecars that died again. Returns their number.

    One that cannot be started keeps its place, for the next call.
    """
    revived, failure = 0, None
    with _managed_lock:
        for sidecar in _managed.values():
            if sidecar.alive():
                continue
            try:
                sidecar.start()
                revived += 1
            except GatewayError as error:
                failure = error
    if failure is not None:
        raise failure
    return revived


def shutdown():
    with _managed_lock:
        sidecars = list(_managed.values())
        _managed.clear()
    for sidecar in sidecars:
        sidecar.stop()


def _forget():
    """In a forked child: the sidecars belong to the parent, and end with it. The child only connects to them."""
    global _managed_lock
    _managed_lock = threading.Lock()
    for sidecar in _managed.values():
        process = sidecar.process
        if process is not None:
            process.stdin.close()  # the sidecar would otherwise wait for the end of this process too
            process.stdout.close()
            sidecar._messages.close()
            process.returncode = 0  # nor is it a child of this process
    _managed.clear()


atexit.register(shutdown)
os.register_at_fork(after_in_child=_forget)
