import argparse
import importlib
import json
import logging
import os
import signal
import sys
import threading
import tomllib
import traceback
from pathlib import Path

from . import gateway, settings
from .conductor import Conductor
from .version import VERSION

SIGNALS = ("SIGINT", "SIGTERM", "SIGTSTP", "SIGTTIN", "SIGINFO")


def _channel(value):
    name, _, weight = str(value).partition(",")
    return (name, int(weight)) if weight else name


def _parser():
    parser = argparse.ArgumentParser(prog="solid-jobs", description="Run SolidJobs executors")
    parser.add_argument("-r", "--require", action="append", default=[],
                        help="module name or .py file defining your tasks (imported in every worker)")
    parser.add_argument("-C", "--config", help="TOML or JSON configuration file")
    parser.add_argument("-c", "--concurrency", type=int, help="worker subinterpreter count")
    parser.add_argument("--channel", action="append", default=[], help="channel name or name,weight")
    parser.add_argument("-t", "--timeout", type=float, help="graceful shutdown timeout in seconds")
    parser.add_argument("--redis-url", help="Redis URL used by the solid-redis sidecar")
    parser.add_argument("--backend", help="where the jobs are stored: redis (default) or solid_engine")
    parser.add_argument("--engine-url", help="SolidEngine server: unix:///path/to.sock or tcp://host:port")
    parser.add_argument("--warm-workers", type=int, help="enable the Warm IPC Pool with N persistent Python processes")
    parser.add_argument("--warm-require", action="append", default=[],
                        help="module preloaded in the warm workers only (never imported in subinterpreters)")
    parser.add_argument("--warm-task", action="append", default=[],
                        help="module.Class always run in the warm pool (compatibility registry)")
    parser.add_argument("-v", "--version", action="version", version=f"solid-jobs {VERSION}")
    return parser


def _load_file(path):
    raw = Path(path).read_bytes()
    return json.loads(raw) if str(path).endswith(".json") else tomllib.loads(raw.decode("utf-8"))


def _import_requirement(requirement):
    path = Path(requirement)
    if requirement.endswith(".py") and path.exists():
        directory = str(path.resolve().parent)
        if directory not in sys.path:
            sys.path.insert(0, directory)
        requirement = path.stem
    importlib.import_module(requirement)
    return requirement


def main(argv=None):
    options = _parser().parse_args(argv)
    config = settings.config()
    values = _load_file(options.config) if options.config else {}

    url = options.redis_url or values.get("redis_url") or values.get("redis", {}).get("url")
    if url:
        config.redis_url = url
    engine_url = options.engine_url or values.get("engine_url") or values.get("url")
    if engine_url:
        config.url = engine_url
    if values.get("backends"):
        config.backends = values["backends"]
    if values.get("channel_backends"):
        config.channel_backends = values["channel_backends"]
    backend = options.backend or values.get("backend")
    if backend:
        config.backend = backend
    concurrency = options.concurrency or values.get("concurrency")
    if concurrency:
        config.concurrency = concurrency
    channels = [_channel(c) for c in options.channel] or [_channel(c) for c in values.get("channels", [])]
    if channels:
        config.channels = channels
    timeout = options.timeout or values.get("timeout")
    if timeout:
        config.shutdown_timeout = timeout
    warm = values.get("warm_pool", {})
    warm_workers = options.warm_workers or warm.get("workers")
    if warm_workers or warm.get("enabled"):
        config.configure_execution(warm_pool={**warm, "enabled": True, **({"workers": warm_workers} if warm_workers else {})})
    config.warm_requires = [*values.get("warm_require", []), *options.warm_require]
    config.configure_execution(registry={name: "warm" for name in [*values.get("warm_tasks", []), *options.warm_task]})
    config.requires = [_import_requirement(r) for r in [*values.get("require", []), *options.require]]

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    server = Conductor(config=config)
    wake = threading.Event()
    state = {"signals": []}

    def handler(signum, _frame):
        state["signals"].append(signal.Signals(signum).name)
        wake.set()

    previous = {}
    for name in SIGNALS:
        if hasattr(signal, name):
            previous[name] = signal.signal(getattr(signal, name), handler)
    try:
        server.start()
        channels = ", ".join(f"{name} ({config.backend_name_for(name)})" for name in config.channels)
        config.logger.info("solid-jobs %s started: channels %s", VERSION, channels)
        _wait_for_shutdown(server, wake, state)
    finally:
        _stop(server)
        # Not earlier: a second signal would end the process at once and cut the jobs.
        for name, old in previous.items():
            signal.signal(getattr(signal, name), old)
    if server.degraded:
        config.logger.error("solid-jobs ends with status 1 because of %s", ", ".join(server.degraded))
        return 1
    return 0


def _stop(server):
    try:
        server.stop()
    except BaseException:
        _end_now(server)
    if server.abandoned:
        _end_now(server)


def _end_now(server):
    """Python cannot end a subinterpreter that runs a job, and would wait for it or crash at its own end."""
    if sys.exception() is not None:
        traceback.print_exc()
    server.config.logger.error("solid-jobs ends without %s; Recovery gives the jobs back",
                               ", ".join(server.abandoned) or "waiting for its workers")
    gateway.shutdown()
    logging.shutdown()
    sys.stdout.flush()
    sys.stderr.flush()
    os._exit(1)


def _wait_for_shutdown(server, wake, state):
    """Until a signal, or until the server no longer runs: the application has stopped it, or a part of it has ended by
    itself. The server cannot replace this part, so the process ends, and its supervisor starts another one."""
    while server.running():
        wake.wait(0.5)
        wake.clear()
        while state["signals"]:
            if _handle(server, state["signals"].pop(0)):
                return
        remote = server.next_control_signal()
        if remote and _handle(server, f"SIG{remote}"):
            return


def _handle(server, name):
    if name in ("SIGINT", "SIGTERM"):
        return True
    if name == "SIGTSTP":
        server.quiet()
    elif name in ("SIGTTIN", "SIGINFO"):
        for thread in threading.enumerate():
            logging.getLogger("solid_jobs").info("Thread %s alive=%s", thread.name, thread.is_alive())
    return False


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
