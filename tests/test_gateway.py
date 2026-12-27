"""The protocol between Python and the Ruby sidecar."""
import fcntl
import gc
import json
import os
import resource
import shutil
import signal
import socket
import subprocess
import tempfile
import threading
import time
import unittest

from solid_jobs import Blueprint, Publisher, RedisCommandError, RedisConnectionError, errors, gateway, settings
from solid_jobs.ipc import GatewayPool
from solid_jobs.utilities import is_silent
from tests.helpers import REDIS_URL, IsolatedTestCase, wait_for
from tests.support.lossy_redis import LossyRedis


def talk(socket_path, chunks, count):
    """Speaks to the sidecar without the client of this package. Returns the lines it answers until it closes, or until
    ``count`` lines have come."""
    received = b""
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
        client.settimeout(20)
        client.connect(socket_path)

        def send():
            try:
                for chunk in chunks:
                    client.sendall(chunk)
            except OSError:
                pass

        sender = threading.Thread(target=send)
        sender.start()
        try:
            while received.count(b"\n") < count and (chunk := client.recv(65_536)):
                received += chunk
        except ConnectionResetError:
            pass
        client.shutdown(socket.SHUT_RDWR) if received.count(b"\n") >= count else None
        sender.join()
    return [json.loads(line) for line in received.splitlines()]


def request(*command):
    return json.dumps({"command": command[0], "args": command[1:]}).encode() + b"\n"


def sidecar_of(socket_path):
    """The process of the sidecar behind this socket."""
    lines = subprocess.run(["ps", "-axo", "pid=,command="], capture_output=True, text=True).stdout.splitlines()
    line = next((line for line in lines if "solid_redis_gateway" in line and socket_path in line), None)
    return line and int(line.split()[0])


class FakeSidecar:
    """Answers what it is told to: ``answer(connection, request number)``."""

    def __init__(self, answer, timeout=0.3):
        self.directory = tempfile.mkdtemp(prefix="sj-fake-")
        self.answer = answer
        self.requests = 0
        self.server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        path = os.path.join(self.directory, "s.sock")
        self.server.bind(path)
        self.server.listen(8)
        threading.Thread(target=self._accept, daemon=True).start()
        self.pool = GatewayPool(path, timeout=timeout)

    def _accept(self):
        while True:
            try:
                connection, _ = self.server.accept()
            except OSError:
                return
            threading.Thread(target=self._serve, args=(connection,), daemon=True).start()

    def _serve(self, connection):
        with connection:
            try:
                while connection.recv(1 << 20):
                    self.requests += 1
                    self.answer(connection, self.requests)
            except OSError:
                pass

    def close(self):
        self.pool.close()
        self.server.close()
        shutil.rmtree(self.directory, ignore_errors=True)


class GatewayTest(IsolatedTestCase):
    def fake(self, answer, **options):
        fake = FakeSidecar(answer, **options)
        self.addCleanup(fake.close)
        return fake.pool

    def answers(self, *lines):
        replies = iter(lines)
        return self.fake(lambda connection, _number: connection.sendall(next(replies)))

    def test_a_request_that_is_too_long_ends_its_connection(self):
        self.redis_config()
        long = request("ECHO", "x" * (65 * 1024 * 1024))
        replies = talk(gateway.ensure(REDIS_URL, self.config.ruby_command),
                       [long, request("PING"), request("PING")], 3)
        self.assertEqual((replies[0]["status"], len(replies)), ("ERROR", 1), str(replies)[:300])

    def test_a_request_that_is_too_long_is_refused_before_it_leaves_and_the_others_are_served(self):
        self.redis_config()
        self.redis.call("SET", "k", "v")
        with self.assertRaises(RedisCommandError):
            self.redis.call("SET", "big", "x" * (65 * 1024 * 1024))
        self.assertEqual(self.redis.call("GET", "k"), "v")

    def test_a_message_of_the_sidecar_does_not_quote_the_request(self):
        self.redis_config()
        [reply] = talk(gateway.ensure(REDIS_URL, self.config.ruby_command),
                       [b'{"command":"SET","args":["k","secret-of-a-customer"\n'], 1)
        self.assertEqual(reply["status"], "ERROR")
        self.assertNotIn("secret", json.dumps(reply))

    def test_bytes_that_are_not_text_keep_their_value_in_both_directions(self):
        self.redis_config()
        value = b'"\xff\x00\xc3\xa9\xfe'
        self.redis.call("SET", "clé", value)
        self.assertEqual(self.redis.execute(["GET", "clé"], exact=True), value)
        self.assertEqual(self.redis.call("GET", "clé"), value.decode("utf-8", "replace"))
        self.assertEqual(self.redis.call("STRLEN", "clé"), 6)
        self.redis.call("SET", "text", "é")
        self.assertEqual(self.redis.execute(["GET", "text"], exact=True), "é")

    def test_only_a_command_that_may_run_twice_is_sent_again_after_a_lost_reply(self):
        relay = LossyRedis(REDIS_URL)
        self.addCleanup(relay.close)
        self.redis_config(redis_url=relay.url)
        relay.lose_reply("counter")
        with self.assertRaises(RedisConnectionError) as raised:
            self.redis.call("INCR", "counter")
        self.assertTrue(raised.exception.outcome_unknown)
        self.assertEqual(self.redis.call("GET", "counter"), "1")
        relay.lose_reply("member")
        self.assertEqual(self.redis.idempotent_call("ZADD", "set", 1, "member"), 0, "the first one had been applied")
        relay.lose_reply("mixed")
        with self.assertRaises(RedisConnectionError) as raised:
            with self.redis.pipelined() as pipeline:
                pipeline.idempotent_call("SET", "mixed", 1)
                pipeline.call("INCR", "mixed")
        self.assertTrue(raised.exception.outcome_unknown)
        relay.lose_reply("safe")
        with self.redis.pipelined() as pipeline:
            pipeline.idempotent_call("SET", "safe", 1)
            pipeline.idempotent_call("SADD", "safe-set", 1)
        self.assertEqual(pipeline.results, ["OK", 0])

    def test_a_reply_that_cannot_be_read_or_that_nobody_has_asked_for_ends_the_connection(self):
        pool = self.answers(b'not json\n{"status":"OK","data":"late"}\n',
                            b'{"status":"OK","data":1}\n{"status":"OK","data":"unasked"}\n',
                            b'{"status":"OK","data":2}\n', b'{"status":"OK","data":3}\n')
        for _ in range(2):  # both replies came with something behind them: nobody knows whose they are
            with self.assertRaises(RedisConnectionError) as raised:
                pool.call("GET", "a")
            self.assertTrue(raised.exception.outcome_unknown)
        self.assertEqual((pool.call("GET", "b"), pool.call("GET", "c")), (2, 3))

    def test_a_connection_with_something_to_read_is_not_used_again(self):
        def answer(connection, number):
            connection.sendall(b'{"status":"OK","data":%d}\n' % number)
            if number == 1:
                time.sleep(0.05)
                connection.sendall(b'{"status":"OK","data":"unasked"}\n')

        pool = self.fake(answer)
        self.assertEqual(pool.call("GET", "a"), 1)
        time.sleep(0.15)
        self.assertEqual(pool.call("GET", "b"), 2)

    def test_a_connection_is_not_used_again_after_a_timeout(self):
        def answer(connection, number):
            if number == 1:
                time.sleep(0.4)
                connection.sendall(b'{"status":"OK","data":"late"}\n')
            else:
                connection.sendall(b'{"status":"OK","data":"mine"}\n')

        pool = self.fake(answer)
        with self.assertRaises(RedisConnectionError) as raised:
            pool.call("GET", "a")
        self.assertTrue(raised.exception.outcome_unknown)
        self.assertEqual(pool.call("GET", "b"), "mine")

    def test_a_connection_is_not_used_again_after_an_interruption(self):
        def answer(connection, number):
            time.sleep(0.2 if number == 1 else 0)
            connection.sendall(b'{"status":"OK","data":%d}\n' % number)

        def interrupted(_number, _frame):
            raise KeyboardInterrupt

        pool = self.fake(answer, timeout=5)
        self.addCleanup(signal.signal, signal.SIGALRM, signal.signal(signal.SIGALRM, interrupted))
        signal.setitimer(signal.ITIMER_REAL, 0.1)
        with self.assertRaises(KeyboardInterrupt):
            pool.call("GET", "a")
        time.sleep(0.2)
        self.assertEqual(pool.call("GET", "b"), 2)

    def test_a_publication_is_only_confirmed_by_replies_that_fit_its_commands(self):
        for data in (["OK", 1, 1], [1, "OK"], [1, "OK", 0], [True, "OK", 1], "OK", None):
            pool = self.answers(json.dumps({"status": "OK", "data": data}).encode() + b"\n")
            config = Blueprint(redis_url=REDIS_URL)
            config._redis_pool = pool
            with self.assertRaises(errors.RedisProtocolError, msg=str(data)) as raised:
                Publisher(config).publish({"task": "X", "arguments": []})
            self.assertTrue(raised.exception.outcome_unknown)

    def test_a_process_that_only_publishes_starts_its_sidecar_again_when_it_has_died(self):
        self.redis_config()
        self.assertEqual(self.redis.call("SET", "k", "v"), "OK")
        os.kill(sidecar_of(self.redis.socket_path), signal.SIGKILL)
        wait_for(lambda: not sidecar_of(self.redis.socket_path))

        def answered():
            try:
                return self.redis.call("SET", "k", "v")
            except RedisConnectionError:
                return None

        self.assertEqual(wait_for(answered, timeout=5), "OK")

    def test_a_sidecar_that_could_not_be_started_again_is_tried_again_on_the_same_socket(self):
        directory = tempfile.mkdtemp(prefix="sj-ruby-")
        self.addCleanup(shutil.rmtree, directory)
        switched = os.path.join(directory, "ruby")

        def install(body):
            with open(switched, "w") as file:
                file.write(f"#!/bin/sh\n{body}\n")
            os.chmod(switched, 0o755)

        ruby = os.environ.get("SOLID_JOBS_RUBY", "ruby").split()[0]
        install(f'exec {ruby} "$@"')
        socket_path = gateway.ensure(REDIS_URL, [switched])
        install('echo "no Ruby for now" >&2; exit 1')
        os.kill(sidecar_of(socket_path), signal.SIGKILL)
        with self.assertRaisesRegex(gateway.GatewayError, "no Ruby for now"):
            wait_for(gateway.revive)  # it returns 0 until the system reports the end of the process
        install(f'exec {ruby} "$@"')
        self.assertEqual(gateway.revive(), 1)
        pool = GatewayPool(socket_path)
        self.addCleanup(pool.close)
        self.assertEqual(pool.call("SET", "k", "v"), "OK")

    def test_a_connection_with_a_high_descriptor_is_checked_too(self):
        limits = resource.getrlimit(resource.RLIMIT_NOFILE)
        self.addCleanup(resource.setrlimit, resource.RLIMIT_NOFILE, limits)
        resource.setrlimit(resource.RLIMIT_NOFILE, (max(limits[0], 2048), limits[1]))
        for wanted in (3, 1500):
            pair = socket.socketpair()
            ours = socket.socket(fileno=fcntl.fcntl(pair[0], fcntl.F_DUPFD, wanted))
            pair[0].close()
            with ours, pair[1] as theirs:
                ours.settimeout(5)
                self.assertEqual((ours.fileno() > 1023, is_silent(ours, 5), ours.gettimeout()), (wanted > 1023, True, 5))
                theirs.sendall(b"x")
                self.assertFalse(is_silent(ours, 5))
                self.assertEqual((ours.recv(9), is_silent(ours, 5)), (b"x", True))
                theirs.close()
                self.assertFalse(is_silent(ours, 5))
            self.assertFalse(is_silent(ours, 5))

    def test_a_forked_process_has_its_own_connections_and_leaves_the_sidecar_to_its_parent(self):
        """gunicorn --preload, multiprocessing with "fork"."""
        self.redis_config()
        self.redis.call("SET", "k", "parent")
        path, results = self.redis.socket_path, os.pipe()
        child = os.fork()
        if child == 0:
            replies = []
            try:
                for turn in range(300):
                    replies.append(self.redis.call("ECHO", f"child {turn}") == f"child {turn}")
            finally:
                os.write(results[1], json.dumps([len(replies), all(replies)]).encode())
                gateway.shutdown()  # what the end of a process does
                os._exit(0)
        replies = [self.redis.call("ECHO", f"parent {turn}") == f"parent {turn}" for turn in range(300)]
        os.waitpid(child, 0)
        self.assertEqual(json.loads(os.read(results[0], 100)), [300, True])
        self.assertTrue(all(replies))
        self.assertTrue(os.path.exists(path), "the child has removed the socket of its parent")
        self.assertEqual(self.redis.call("GET", "k"), "parent")

    def test_the_connection_of_a_thread_ends_with_it(self):
        self.redis_config()
        self.redis.call("PING")
        clients = lambda: len(self.redis.call("CLIENT", "LIST").splitlines())
        before = clients()
        for _ in range(3):
            threads = [threading.Thread(target=self.redis.call, args=("PING",)) for _ in range(20)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join()
        del threads, thread
        gc.collect()
        wait_for(lambda: clients() <= before + 1, timeout=5)


def tearDownModule():
    settings.reset()
    gateway.shutdown()


if __name__ == "__main__":
    unittest.main()
