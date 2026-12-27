import socket
import struct
import threading
import uuid
import zlib
from types import SimpleNamespace

MAGIC = 0x474E4553
HEADER = struct.Struct("<IBBHQI")
NAMES = {1: "ping", 2: "push", 3: "claim", 4: "ack", 5: "nack", 6: "extend"}
CODES = {"bad_request": 1, "not_found": 2, "stale_reservation": 3, "invalid_state": 4, "overloaded": 5, "internal": 7,
         "shutting_down": 8}
FIRST_ID = "00000000-0000-4000-8000-000000000001"


def frame(type, id, body):
    header = HEADER.pack(MAGIC, 1, type, 0, id, len(body))
    return header + body + struct.pack("<I", zlib.crc32(body, zlib.crc32(header)))


class FakeEngine:
    """A small SolidEngine in memory, whose answers a test can replace: errors, silence, a cut connection."""

    def __init__(self):
        self.jobs = []
        self.calls = []
        self.claimed_channels = []
        self.reservations = 0
        self._answers = []
        self._lock = threading.RLock()
        self._sockets = set()
        self._server = socket.create_server(("127.0.0.1", 0))
        self.url = f"tcp://127.0.0.1:{self._server.getsockname()[1]}"
        threading.Thread(target=self._accept, daemon=True).start()

    def answer(self, on, answer, times=1, after=False):
        """The next ``times`` requests of this kind get ``answer``: an error code, "close", "silence" or a function that
        gives a frame. With ``after``, the engine has done the work before."""
        rule = SimpleNamespace(on=on, answer=answer, times=times, after=after, hits=0)
        self._answers.append(rule)
        return rule

    def count(self, name):
        return self.calls.count(name)

    def add(self, payload, id=FIRST_ID, channel=None, max_attempts=0, delay_ms=0):
        payload = payload.encode() if isinstance(payload, str) else payload
        id = uuid.UUID(id).int if isinstance(id, str) else id
        job = SimpleNamespace(id=id, payload=payload, channel=channel, max_attempts=max_attempts, delay_ms=delay_ms,
                              attempts=0, state="ready", extended=0, delays=[], reservation=0)
        self.jobs.append(job)
        return job

    def states(self):
        return [job.state for job in self.jobs]

    def close(self):
        self._end(self._server)
        for connection in list(self._sockets):
            self._end(connection)

    def _end(self, connection):
        self._sockets.discard(connection)
        try:
            connection.shutdown(socket.SHUT_RDWR)  # on Linux, close does not end a call that waits in another thread
        except OSError:
            pass
        connection.close()

    def _accept(self):
        while True:
            try:
                connection, _ = self._server.accept()
            except OSError:
                return
            connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            self._sockets.add(connection)
            threading.Thread(target=self._serve, args=(connection,), daemon=True).start()

    def _serve(self, connection):
        try:
            with connection.makefile("rb") as stream:
                while len(header := stream.read(HEADER.size)) == HEADER.size:
                    _, _, type, _, id, length = HEADER.unpack(header)
                    body = stream.read(length)
                    stream.read(4)
                    self._reply(connection, type, id, body)
        except (OSError, ValueError):
            pass
        self._end(connection)

    def _reply(self, connection, type, id, body):
        name = NAMES[type]
        with self._lock:
            self.calls.append(name)
            rule = next((rule for rule in self._answers if rule.on == name and rule.hits < rule.times), None)
            if rule is not None:
                rule.hits += 1
            result = getattr(self, f"_{name}")(body) if rule is None or rule.after else None
        if rule is None:
            connection.sendall(self._error(id, result) if isinstance(result, str) else frame(type | 0x80, id, result))
        elif rule.answer == "close":
            self._end(connection)
        elif callable(rule.answer):
            connection.sendall(rule.answer(type, id, body))
        elif rule.answer != "silence":
            connection.sendall(self._error(id, rule.answer))

    @staticmethod
    def _error(id, code):
        text = f"fake {code}".encode()
        return frame(0xFF, id, struct.pack("<HI", CODES[code], len(text)) + text)

    @staticmethod
    def _identity(body):
        low, high = struct.unpack_from("<QQ", body)
        return (high << 64) | low

    def _ping(self, _body):
        return b""

    def _push(self, body):
        channel, _priority, max_attempts, delay_ms = struct.unpack_from("<HBIQ", body, 16)
        partition = struct.unpack_from("<I", body, 31)[0]
        self.add(bytes(body[39 + partition:]), id=self._identity(body), channel=channel, max_attempts=max_attempts,
                 delay_ms=delay_ms)
        return body[:16] + b"\0"

    def _claim(self, body):
        channel = struct.unpack_from("<H", body)[0]
        self.claimed_channels.append(channel)
        job = next((job for job in self.jobs if job.state == "ready" and job.channel in (None, channel)), None)
        if job is None:
            return b"\0"
        self.reservations += 1
        job.state, job.attempts, job.reservation = "claimed", job.attempts + 1, self.reservations
        return (b"\1" + struct.pack("<QQ", job.id & (2 ** 64 - 1), job.id >> 64)
                + struct.pack("<QQQII", self.reservations, self.reservations, 0, job.attempts, len(job.payload))
                + job.payload)

    def _reserved(self, body):
        reservation = struct.unpack_from("<Q", body, 16)[0]
        return next((job for job in self.jobs if job.state == "claimed" and job.id == self._identity(body)
                     and job.reservation == reservation), None)

    def _ack(self, body):
        job = self._reserved(body)
        if job is None:
            return "stale_reservation"
        job.state = "completed"
        return b""

    def _nack(self, body):
        job = self._reserved(body)
        if job is None:
            return "stale_reservation"
        job.state = "dead" if body[32] else "ready"  # at once, whatever the delay
        if job.state == "ready":
            job.delays.append(struct.unpack_from("<Q", body, 33)[0])
        return b""

    def _extend(self, body):
        job = self._reserved(body)
        if job is None:
            return "stale_reservation"
        job.extended += 1
        return struct.pack("<Q", 1)
