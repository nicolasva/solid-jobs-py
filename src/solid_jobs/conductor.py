import json
import queue
import sys
import threading
import time
import traceback
from concurrent import interpreters

from . import claim, gateway, keyspace, recovery, settings, worker
from .blueprint import Blueprint, redis_address
from .errors import ConfigurationError, Error, RedisError
from .failure_policy import error_class, error_message
from .heartbeat import INTERVAL, Heartbeat
from .instrumentation import emit, worker_attributes
from .timer import Timer
from .warm import WarmPool

STOP_GRACE = 5.0
STARTUP_TIMEOUT = 30.0
SIDECAR_CHECK = 1.0


class _Member:
    """A worker: its subinterpreter, the queue that commands it, and how it has ended."""

    def __init__(self, name, processor_id, redis):
        self.name = name
        self.processor_id = processor_id
        self.redis = redis  # not a worker of another backend
        self.interpreter = interpreters.create()
        self.control = interpreters.create_queue()
        self.thread = None
        self.ready = threading.Event()
        self.boot_error = None
        self.drained = threading.Event()  # nothing more to read from it
        self.failure = None  # the arguments of Conductor._degrade
        self.status = None  # None while it runs
        self.counts = {}


class Conductor:
    """Runs N executor subinterpreters + a scheduler and a heartbeat thread for one node, and N subinterpreters per
    backend that is not Redis (SolidEngine). Without a channel served by Redis, there is no scheduler, no heartbeat and no
    Ruby sidecar.

    Redis traffic of every component goes through the Ruby solid-redis sidecar
    over a 0600 Unix socket; the workers hold no Redis client of their own.
    """

    def __init__(self, config=None, stop_grace=STOP_GRACE):
        self.config = config or settings.config()
        self.stop_grace = stop_grace
        self.identity = self.config.identity
        self.started_at = time.time()
        # The names of the parts that the last stop() could not end. One of them may still be running a job, and Python
        # cannot end it: this process has to.
        self.abandoned = []
        self._control_failed = False
        self._reset()

    def _reset(self):
        # The names of the parts that have ended by themselves since the start, see _keep.
        self.degraded = []
        self._started = False
        self._members = []
        self._threads = {}
        self._messages = None
        self._requests = queue.SimpleQueue()
        self._stopping = threading.Event()
        self._stop_messages = threading.Event()
        self._stop_heartbeat = threading.Event()
        self._quiet = threading.Event()
        self._warm_pool = None
        self._work = {}
        self._counts = threading.Lock()
        self._processed = self._failed = 0

    def running(self):
        """False before the start and after the stop. Also as soon as a part has ended by itself: the others still work,
        until somebody calls ``stop``."""
        return self._started and not self.degraded

    def start(self):
        if self._started:
            raise Error("Conductor is already running")
        if self.abandoned:
            raise Error(f"Conductor cannot start again: its last stop did not end {', '.join(self.abandoned)}")
        self._reset()
        config = self.config
        paths = [path for path in sys.path if path]
        try:
            self._refuse_channels_of_another_redis()
            self._start_warm_pool(paths)
            snapshot = config.snapshot()
            self._messages = interpreters.create_queue()
            self._spawn("messages", self._read_messages)
            self._spawn("sidecars", self._keep_sidecars)
            if config.redis_channel_entries:
                # This identity: what a previous server of this process has left.
                recovery.call(config, dead_identities=(self.identity,), host_only=True)
                self._start_heartbeat(snapshot)
                for processor_id in range(config.concurrency):
                    self._start_worker(f"worker {processor_id}", processor_id, None, snapshot, paths)
                self._start_scheduler(snapshot)
            self._start_backend_workers(snapshot, paths)
            self._await_ready()
        except BaseException:
            self._shut_down(self.stop_grace)
            raise
        self._tell("start")
        self._started = True
        config.fire("startup", self)
        return self

    def _refuse_channels_of_another_redis(self):
        """The workers only read the Redis of ``redis_url``. In another one, the jobs of their channels would wait for ever."""
        elsewhere = self.config.channels_of_another_redis()
        if elsewhere:
            places = ", ".join(f"{channel} (backend {name}, {url})" for channel, name, url in elsewhere)
            raise ConfigurationError(
                f"This server only reads {redis_address(self.config.redis_url)} (redis_url). The jobs of some of its channels "
                f"are in another Redis, where they would wait for ever: {places}. Give redis_url and the backend the same "
                "address, or remove the url of the backend, or take these channels out of channels and start a server for "
                "that Redis")

    def quiet(self):
        if self._started:
            self._tell("quiet")
            self._quiet.set()
            self.config.fire("quiet", self)
        return self

    def stop(self):
        """Returns ``{"status": ..., "processed": ..., "failed": ...}`` for each worker.

        All workers are told at once and have the same time to end: ``shutdown_timeout`` for the job in progress, which is
        then interrupted, and the grace. The heartbeat comes last: without it, another server would take the jobs that
        still run here. What does not end is ``abandoned``.
        """
        if not self._started:
            return []
        results = self._shut_down(self.config.shutdown_timeout + self.stop_grace)
        self.config.fire("shutdown", self)
        return results

    def next_control_signal(self):
        """The next signal that ``Node.request_control`` has sent to this server, or None. An outage of Redis does not end
        the server: it is reported once, until Redis answers again."""
        try:
            signal = self.remote_signal()
            self._control_failed = False
            return signal
        except RedisError as error:
            if not self._control_failed:
                self.config.logger.warning("Redis control signals failed, retrying: %s: %s", type(error).__name__, error)
            self._control_failed = True
            return None

    def remote_signal(self):
        if not self.config.redis_channel_entries:
            return None
        return self.config.redis_pool.call("RPOP", keyspace.node_signals(self.identity))

    def warm_pool_stats(self):
        return self._warm_pool.stats() if self._warm_pool else None

    def _start_warm_pool(self, paths):
        options = self.config.warm_pool
        if not options["enabled"]:
            return
        self._warm_pool = WarmPool(options)
        self._warm_pool.start(self.config.snapshot(for_warm_worker=True), paths)
        self.config.warm_socket = self._warm_pool.socket_path

    def _stop_warm_pool(self):
        if self._warm_pool is not None:
            self._warm_pool.stop()
            self._warm_pool = None
            self.config.warm_socket = None

    def _start_backend_workers(self, snapshot, paths):
        """The channels of each other backend have their own workers, each with its own connection to the engine."""
        groups = {}
        for channel, weight in self.config.engine_channel_entries:
            groups.setdefault(self.config.backend_name_for(channel), []).append((channel, weight))
        for name, channels in groups.items():
            backend = json.dumps([name, channels])
            for processor_id in range(self.config.concurrency):
                self._start_worker(f"worker {name}:{processor_id}", processor_id, backend, snapshot, paths)

    def _start_worker(self, name, processor_id, backend, snapshot, paths):
        member = _Member(name, processor_id, redis=backend is None)
        member.interpreter.prepare_main(
            snapshot=snapshot, name=name, processor_id=processor_id, backend=backend, control=member.control,
            messages=self._messages, paths=json.dumps(paths))
        member.thread = threading.Thread(target=self._run_worker, args=(member,), name=f"solid-jobs-{name}", daemon=True)
        self._members.append(member)
        member.thread.start()

    def _run_worker(self, member):
        try:
            member.interpreter.exec(worker.WORKER_CODE)
        except BaseException as error:  # ExecutionFailed carries the worker traceback
            member.failure = (error_class(error), error_message(error))
        self._messages.put(("drained", member.name))
        member.drained.wait(self.stop_grace)  # what an interpreter has sent vanishes with it
        member.status = "crashed" if member.failure else "stopped"
        if member.boot_error is None and (member.failure or not self._stopping.is_set()):
            self._degrade(member.name, *member.failure or (), processor_id=member.processor_id)
        try:
            member.interpreter.close()  # here, because it waits for the threads that the jobs have left
        except Exception as error:
            self.config.logger.warning("SolidJobs %s did not end properly: %s", member.name, error)

    def _start_heartbeat(self, snapshot):
        heartbeat = Heartbeat(Blueprint.from_snapshot(snapshot), self.identity, self.started_at, self.config.concurrency)
        # Publish liveness before workers/scheduler start, so recovery never treats this node as dead.
        heartbeat.beat(self._quiet.is_set())
        self._spawn("heartbeat", self._keep_beating, heartbeat)

    def _keep_beating(self, heartbeat):
        while not self._stop_heartbeat.wait(INTERVAL):
            try:
                self._beat(heartbeat)
            except Exception as error:
                self.config.logger.warning("Redis heartbeat failed, retrying: %s: %s", type(error).__name__, error)
        try:
            self._beat(heartbeat)
            heartbeat.cleanup()
        except Exception as error:
            self.config.logger.warning("Redis heartbeat cleanup failed: %s: %s", type(error).__name__, error)
        finally:
            heartbeat.config.close()

    def _beat(self, heartbeat):
        with self._counts:
            processed, failed = self._processed, self._failed
            self._processed = self._failed = 0
        try:
            heartbeat.beat(self._quiet.is_set(), dict(self._work), processed, failed)
        except BaseException as error:
            if not getattr(error, "outcome_unknown", False):  # otherwise Redis may have counted them already
                self._count(processed, failed)
            raise

    def _count(self, processed, failed):
        with self._counts:
            self._processed += processed
            self._failed += failed

    def _start_scheduler(self, snapshot):
        timer = Timer(Blueprint.from_snapshot(snapshot))
        self._spawn("scheduler", timer.run, self._stopping.is_set)

    def _spawn(self, name, target, *arguments):
        thread = threading.Thread(target=self._keep, args=(name, target, *arguments), name=f"solid-jobs-{name}", daemon=True)
        self._threads[name] = thread
        thread.start()

    def _keep(self, name, work, *arguments):
        """Each part of the server works until the server tells it to stop. One that ends before, or with an error, has met
        a defect. The others would go on as if nothing had happened."""
        failure = ()
        try:
            work(*arguments)
        except BaseException as error:
            failure = (error_class(error), error_message(error), traceback.format_exc())
        if failure or not self._stopping.is_set():
            self._degrade(name, *failure)

    def _degrade(self, name, kind=None, message=None, trace="", job=None, processor_id=None):
        """The server cannot replace this part: ``running`` says so, and the command ends."""
        self.degraded.append(name)
        work = f" while it was handling job {job['id']} ({job['task']})" if job else ""
        self.config.logger.error("SolidJobs %s has ended by itself%s: %s\n%s", name, work,
                                 f"{kind}: {message}" if kind else "no error", trace)
        emit(self.config, "degraded", job or {}, component=name, **worker_attributes(processor_id), error_class=kind,
             error_message=message)

    def _read_messages(self):
        while True:
            last = self._stop_messages.wait(worker.POLL)
            for event, *details in worker.drain(self._messages):
                self._receive(event, *details)
            if last:
                return

    def _receive(self, event, *details):
        if event == "work":
            self._work[str(details[0])] = details[1]
        elif event == "done":
            self._work.pop(str(details[0]), None)
        elif event == "stats":
            self._count(*details)
        elif event == "gateway":
            self._requests.put(details)
        elif event == "booted":
            member = self._member(details[0])
            member.boot_error = details[1]
            member.ready.set()
        elif event == "failed":
            name, kind, message, trace, job = details
            self._member(name).failure = (kind, message, trace, json.loads(job))
        elif event == "ended":
            name, processed, failed = details
            self._member(name).counts = {"processed": processed, "failed": failed}
        elif event == "drained":
            self._member(details[0]).drained.set()

    def _member(self, name):
        return next(member for member in self._members if member.name == name)

    def _keep_sidecars(self):
        """Starts the sidecar of another Redis when a worker asks for it, and starts the ones that died again: they keep
        their socket path, and the workers reconnect on their next request."""
        failing, check_at = False, time.monotonic() + SIDECAR_CHECK
        while True:
            try:
                request = self._requests.get(timeout=max(check_at - time.monotonic(), 0.001))
            except queue.Empty:
                failing = self._revive_sidecars(failing)
                check_at = time.monotonic() + SIDECAR_CHECK
                continue
            if request is None:
                return
            self._open_gateway(*request)

    def _revive_sidecars(self, failing):
        try:
            revived = gateway.revive()
        except Exception as error:
            if not failing:
                self.config.logger.error("SolidJobs sidecar restart failed, trying again: %s", error)
            return True
        if revived:
            self.config.logger.warning("SolidJobs restarted %d dead Ruby sidecar(s)", revived)
        return False

    def _open_gateway(self, name, request, redis_url):
        try:
            answer = (request, gateway.ensure(redis_url, self.config.ruby_command), None)
        except Exception as error:
            answer = (request, None, str(error))
        self._member(name).control.put(answer)

    def _await_ready(self):
        deadline = time.monotonic() + STARTUP_TIMEOUT
        for member in self._members:
            while not member.ready.wait(worker.POLL):
                if member.status == "crashed":
                    raise Error(f"SolidJobs {member.name} crashed during its boot")
                if time.monotonic() >= deadline:
                    raise Error(f"SolidJobs workers did not start within {STARTUP_TIMEOUT}s")
            if member.boot_error is not None:
                raise Error(f"SolidJobs {member.name} failed to boot: {member.boot_error}")

    def _tell(self, command):
        for member in self._members:
            member.control.put(command)

    def _shut_down(self, timeout):
        self._stopping.set()
        self._tell("stop")
        deadline = time.monotonic() + timeout
        self._announce_stop()
        for member in self._members:
            if not self._ended(member.name, member.thread, deadline):
                member.status = "abandoned"
        self._end("scheduler", deadline)
        # Not while a worker may still run its job: another one would run it at the same time.
        if not self.abandoned and any(member.status != "stopped" for member in self._members):
            self._give_back_claims()
        self._stop_messages.set()
        self._end("messages", deadline)
        self._stop_heartbeat.set()
        self._end("heartbeat", max(deadline, time.monotonic() + self.stop_grace))
        self._stop_warm_pool()
        self._requests.put(None)
        self._end("sidecars", max(deadline, time.monotonic() + self.stop_grace))
        self.config.close()
        self._started = False
        return [{"status": member.status, **member.counts} for member in self._members]

    def _announce_stop(self):
        """If this process is killed before its jobs have ended, they are not the cause. The job of a worker that has already
        ended by itself is."""
        if "heartbeat" not in self._threads:  # no worker either
            return
        ended = [member.processor_id for member in self._members if member.name in self.degraded and member.redis]
        try:
            claim.stopping(self.config, self.identity, ended)
        except RedisError as error:
            self.config.logger.warning("SolidJobs could not tell Redis that this server stops: %s: %s", type(error).__name__, error)

    def _end(self, name, deadline):
        if name in self._threads:
            self._ended(name, self._threads[name], deadline)

    def _ended(self, name, thread, deadline):
        if thread is threading.current_thread():  # its work is over: the application stops the server from its event, see _degrade
            return True
        thread.join(max(deadline - time.monotonic(), 0.1))
        if not thread.is_alive():
            return True
        self.config.logger.error("SolidJobs %s did not stop; abandoning it", name)
        self.abandoned.append(name)
        return False

    def _give_back_claims(self):
        """Requeues the claims of the workers that did not end by themselves."""
        if not self.config.redis_channel_entries:
            return
        try:
            recovery.call(self.config, dead_identities=(self.identity,), host_only=True)
        except RedisError as error:
            self.config.logger.warning("Could not requeue the claims of this node: %s", error)
