"""Entry point executed inside each worker subinterpreter (PEP 734, own GIL)."""

import itertools
import json
import logging
import math
import queue
import sys
import threading
import time
import traceback

from .errors import GatewayError

WORKER_CODE = (
    "from solid_jobs import worker\n"
    "worker.main(snapshot, name, processor_id, backend, control, messages, paths)\n"
)
POLL = 0.05


def drain(messages):
    """The messages of a cross-interpreter queue. Its get(timeout=...) busy-spins on 3.14 and starves the jobs."""
    while True:
        try:
            yield messages.get_nowait()
        except queue.Empty:
            return


class _Gateways:
    """Asks the server for the sidecar of a Redis that the server itself does not use: it starts one for all workers."""

    def __init__(self, name, messages):
        self.name = name
        self.messages = messages
        self._answers = {}
        self._ids = itertools.count(1)

    def ask(self, redis_url, _ruby_command):
        request, answers = next(self._ids), queue.SimpleQueue()
        self._answers[request] = answers
        try:
            self.messages.put(("gateway", self.name, request, redis_url))
            while True:
                try:
                    socket_path, error = answers.get(timeout=POLL)  # ExecutionHalt could not end a longer wait
                    break
                except queue.Empty:
                    pass
        finally:
            del self._answers[request]
        if socket_path is None:
            raise GatewayError(error)
        return socket_path

    def answer(self, request, socket_path, error):
        if request in self._answers:
            self._answers[request].put((socket_path, error))


def main(snapshot, name, processor_id, backend, control, messages, paths):
    """``backend``: None for the channels in Redis, otherwise the JSON of ``[name of the backend, its channels]``."""
    for path in reversed(json.loads(paths)):
        if path not in sys.path:
            sys.path.insert(0, path)

    from . import settings
    from .backends import Worker
    from .blueprint import Blueprint
    from .engine import Engine
    from .failure_policy import error_class, error_message

    config = None
    gateways = _Gateways(name, messages)
    try:
        config = Blueprint.from_snapshot(snapshot)
        if not logging.getLogger().handlers:
            logging.basicConfig(level=config.logger.getEffectiveLevel(),
                                format=f"%(asctime)s %(levelname)s [{name.replace(' ', '-')}] %(message)s")
        settings.use_config(config)
        config.gateway_provider = gateways.ask
        if backend is None:
            runner = Engine(config, identity=config.identity, processor_id=processor_id, heartbeat=messages)
            config.redis_pool.call("PING")
        else:
            runner = Worker(config, *json.loads(backend), processor_id=processor_id)
    except BaseException as error:
        messages.put(("booted", name, f"{type(error).__name__}: {error}"))
        if config is not None:
            config.close()
        return
    messages.put(("booted", name, None))

    commands = queue.Queue()
    begun, finished = threading.Event(), threading.Event()

    def listen():
        interrupt_at = math.inf
        while not finished.wait(POLL):
            for message in drain(control):
                if isinstance(message, tuple):
                    gateways.answer(*message)
                    continue
                commands.put(message)
                if message == "stop":
                    interrupt_at = time.monotonic() + config.shutdown_timeout
                if message in ("start", "stop"):
                    begun.set()
            if time.monotonic() >= interrupt_at and runner.interrupt_current():
                interrupt_at = math.inf

    listener = threading.Thread(target=listen, name="solid-jobs-listener")
    listener.start()
    try:
        begun.wait()  # no worker takes a job before all are ready: a start that fails has not run any
        result = runner.run(commands)
    except BaseException as error:
        # Not raised again: Python 3.14 never leaves an interpreter whose last error has no readable message.
        job = runner.job and {key: runner.job.get(key) for key in ("id", "channel", "task")}
        messages.put(("failed", name, error_class(error), error_message(error), "".join(traceback.format_exception(error)),
                      json.dumps(job)))
    else:
        messages.put(("ended", name, result["processed"], result["failed"]))
    finally:
        finished.set()
        listener.join()
