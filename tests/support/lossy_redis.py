import socket
import threading
from types import SimpleNamespace
from urllib.parse import urlsplit


class _Link:
    def __init__(self, client, redis):
        self.client = client
        self.redis = redis
        self.lose_next = False


class LossyRedis:
    """A relay in front of Redis that loses requests or replies, as a broken connection does, or answers an error itself."""

    def __init__(self, redis_url):
        parts = urlsplit(redis_url)
        self.target = (parts.hostname, parts.port)
        self.database = parts.path.strip("/") or "0"
        self.rules = []
        self._links = set()
        self._server = socket.create_server(("127.0.0.1", 0), backlog=64)
        self.url = f"redis://127.0.0.1:{self._server.getsockname()[1]}{parts.path}"
        threading.Thread(target=self._accept, daemon=True).start()

    def lose_request(self, match, times=1):
        """The next ``times`` requests that contain ``match`` are cut before Redis gets them..."""
        return self._rule("request", match, times)

    def lose_reply(self, match, times=1):
        """... or after Redis has run them..."""
        return self._rule("reply", match, times)

    def refuse(self, match, message, times=1):
        """... or are answered with this error, and Redis does not get them."""
        return self._rule("error", match, times, message)

    def delay(self, match, seconds):
        """The next request that contains ``match`` is cut, and Redis gets it ``seconds`` later."""
        rule = self._rule("late", match, 1)
        rule.seconds, rule.arrived = seconds, False
        return rule

    def cut(self):
        for link in list(self._links):
            self._end(link)

    def close(self):
        try:
            self._server.shutdown(socket.SHUT_RDWR)  # on Linux, close does not end the call that waits in another thread
        except OSError:
            pass
        self._server.close()
        self.cut()

    def _rule(self, kind, match, times, message=None):
        self.rules.append(SimpleNamespace(kind=kind, match=match.encode(), times=times, message=message, hits=0))
        return self.rules[-1]

    def _accept(self):
        while True:
            try:
                client, _ = self._server.accept()
            except OSError:
                return
            try:
                redis = socket.create_connection(self.target)
            except OSError:
                client.close()
                continue
            for end in (client, redis):
                end.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            link = _Link(client, redis)
            self._links.add(link)
            for work in (self._requests, self._replies):
                threading.Thread(target=self._relay, args=(work, link), daemon=True).start()

    def _relay(self, work, link):
        try:
            work(link)
        except OSError:
            pass
        self._end(link)

    def _requests(self, link):
        while chunk := link.client.recv(1 << 20):
            rule = next((rule for rule in self.rules if rule.hits < rule.times and rule.match in chunk), None)
            if rule is None:
                link.redis.sendall(chunk)
                continue
            rule.hits += 1
            if rule.kind == "late":
                threading.Timer(rule.seconds, self._deliver, (chunk, rule)).start()
            if rule.kind in ("request", "late"):
                return
            if rule.kind == "error":
                link.client.sendall(f"-{rule.message}\r\n".encode())
            else:
                link.lose_next = True
                link.redis.sendall(chunk)

    def _deliver(self, chunk, rule):
        """Over a connection of its own: the one of the request has gone."""
        with socket.create_connection(self.target) as redis:
            redis.sendall(f"SELECT {self.database}\r\n".encode())
            redis.recv(1 << 10)
            redis.sendall(chunk)
            redis.recv(1 << 20)
        rule.arrived = True

    @staticmethod
    def _replies(link):
        while chunk := link.redis.recv(1 << 20):
            if link.lose_next:
                return
            link.client.sendall(chunk)

    def _end(self, link):
        self._links.discard(link)
        for end in (link.client, link.redis):
            try:
                end.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            end.close()

