import importlib
import json
import logging
import os
import secrets
import socket
import time
from urllib.parse import urlsplit

from . import gateway, keyspace
from .backends import Redis, SolidEngine
from .errors import ConfigurationError, RedisCommandError, RedisError
from .instrumentation import NullInstrumenter
from .interceptors import InterceptorRegistry
from .ipc import GatewayPool
from .warm import supervisor as warm_supervisor
from .warm.client import WarmClient
from .utilities import class_path, constantize, stringify_keys

DEFAULT_TASK_OPTIONS = {"channel": "default", "max_failures": 25}
CHANNEL_ORDERS = ("priority", "weighted", "shuffle")
EXECUTION_MODES = ("native", "warm", "auto")
REDIS_ADAPTERS = ("redis", "solid_redis")
KEYSPACE_PROBE_TTL = 30.0


def _normalize_channels(values):
    if isinstance(values, str):
        values = [values]
    entries = []
    for value in values:
        name, weight = value if isinstance(value, (list, tuple)) else (value, 1)
        name, weight = str(name), int(weight)
        if weight <= 0:
            raise ValueError("Channel weight must be positive")
        entries.append((name, weight))
    return entries


def _redis_server(url):
    """The server and the database of a Redis URL, without the credentials."""
    parts = urlsplit(url)
    if parts.scheme in ("unix", "") or not parts.hostname:
        return url
    return parts.scheme, parts.hostname, parts.port or 6379, parts.path.strip("/") or "0"


def redis_address(url):
    """A Redis URL that can be shown: without its user and password."""
    parts = urlsplit(url)
    return parts._replace(netloc=parts.netloc.rpartition("@")[2]).geturl()


class Blueprint:
    """Runtime configuration. Redis is reached through the Ruby solid-redis sidecar."""

    def __init__(self, redis_url=None, concurrency=5, channels=("default",), gateway_socket=None):
        self.redis_url = redis_url or os.environ.get("REDIS_URL", "redis://127.0.0.1:6379/0")
        self.gateway_socket = gateway_socket or os.environ.get("SOLID_JOBS_GATEWAY_SOCKET")
        self.ruby_command = tuple(os.environ.get("SOLID_JOBS_RUBY", "ruby").split())
        self.concurrency = int(concurrency)
        self._channels = _normalize_channels(channels)
        self._default_task_options = dict(DEFAULT_TASK_OPTIONS)
        self.publish_interceptors = InterceptorRegistry()
        self.execute_interceptors = InterceptorRegistry()
        self.on_complex_arguments = "raise"
        self.poll_interval_average = 5.0
        self.shutdown_timeout = 25.0
        self._channel_order = "weighted"
        self.reliable_fetch = True
        self.retry_base_delay = 15.0
        self.retry_max_delay = 3_600.0
        self._max_crashes = 3
        self.mixed = False  # set in the workers of a server that also has channels of another backend than Redis
        self.discarded_limit = 10_000
        self.discarded_retention = 180 * 24 * 60 * 60
        self.logger = logging.getLogger("solid_jobs")
        self.identity = f"{socket.gethostname()}:{os.getpid()}:{secrets.token_hex(6)}"
        self.instrumenter = NullInstrumenter()
        self.requires = []
        self.warm_requires = []
        self._execution_default_mode = "native"
        self.execution_registry = {}
        self._warm_pool = dict(warm_supervisor.DEFAULTS)
        self.warm_socket = None
        self._warm_client = None
        self._callbacks = {}
        self._redis_pool = None
        # Where the jobs are stored: "redis" (through solid-redis), "solid_engine" (at ``url``), or a name of ``backends``.
        self.backend = "redis"
        self.url = None
        self._backends = {}
        self._channel_backends = {}
        self._adapters = {}
        self._keyspace_probes = {}
        # ``(redis_url, ruby_command) -> socket path``, set in the workers of a server: they start no sidecar themselves.
        self.gateway_provider = None

    @property
    def backends(self):
        """Named backends: ``{name: {"adapter": "redis" | "solid_engine", "url": ..., ...}}``."""
        return {name: dict(options) for name, options in self._backends.items()}

    @backends.setter
    def backends(self, definitions):
        self._close_adapters()
        self._backends = {str(name): stringify_keys(options) for name, options in (definitions or {}).items()}

    @property
    def channel_backends(self):
        """The channels that do not use the default backend: ``{"bulk": "solid_engine"}``."""
        return dict(self._channel_backends)

    @channel_backends.setter
    def channel_backends(self, mapping):
        self._channel_backends = {str(channel): str(name) for channel, name in (mapping or {}).items()}

    def backend_name_for(self, channel):
        return self._channel_backends.get(str(channel), self.backend)

    def is_redis_backend(self, name):
        return self._backends.get(name, {}).get("adapter", name) in REDIS_ADAPTERS

    def routed(self):
        """True when a channel can leave the Redis of ``redis_url``."""
        return (bool(self._channel_backends) or not self.is_redis_backend(self.backend)
                or bool(self._backends.get(self.backend, {}).get("url")))

    @property
    def redis_channel_entries(self):
        """The channels served by the Redis workers; ``engine_channel_entries`` has those of the other backends."""
        return [(name, weight) for name, weight in self._channels
                if self.is_redis_backend(self.backend_name_for(name))]

    @property
    def engine_channel_entries(self):
        return [(name, weight) for name, weight in self._channels
                if not self.is_redis_backend(self.backend_name_for(name))]

    def backend_adapter(self, name):
        """The adapter of a backend. It is shared by this configuration; ``build_backend`` makes a new one."""
        if name not in self._adapters:
            self._adapters[name] = self.build_backend(name)
        return self._adapters[name]

    def backend_adapter_for(self, channel):
        return self.backend_adapter(self.backend_name_for(channel))

    @property
    def engine_backend(self):
        """The SolidEngine adapter, None when none is configured."""
        names = [*self._backends, self.backend, *self._channel_backends.values()]
        name = next((name for name in names if not self.is_redis_backend(name)), None)
        return None if name is None else self.backend_adapter(name)

    def build_backend(self, name):
        options = dict(self._backends.get(name, {}))
        adapter, url = options.pop("adapter", name), options.pop("url", None)
        if adapter in REDIS_ADAPTERS:
            return Redis(self._derived(url), owned=True) if url else Redis(self)
        if adapter != "solid_engine":
            raise ConfigurationError(f"unknown backend adapter {adapter!r} for {name!r}")
        url = url or self.url or os.environ.get("SOLID_ENGINE_URL")
        if not url:
            raise ConfigurationError(f"SolidEngine backend {name!r} needs a url")
        try:
            return SolidEngine(url, **options)
        except TypeError as error:
            raise ConfigurationError(f"unknown option of SolidEngine backend {name!r}: {error}") from error

    def _derived(self, redis_url):
        """The configuration of another Redis."""
        derived = Blueprint(redis_url=redis_url, concurrency=self.concurrency)
        derived.gateway_socket = None
        for name in ("ruby_command", "gateway_provider", "logger", "instrumenter"):
            setattr(derived, name, getattr(self, name))
        return derived

    def scoped_to(self, channel):
        """A configuration that only reads this channel, over the connection of this one."""
        scoped = Blueprint(redis_url=self.redis_url, concurrency=1, channels=[(channel, 1)])
        scoped.max_crashes = None  # a program that takes jobs itself has no beat: it looks dead while it works
        scoped._redis_pool = self.redis_pool
        scoped.logger, scoped.instrumenter, scoped.identity = self.logger, self.instrumenter, self.identity
        return scoped

    def local_redis_channel(self, channel):
        """True when the due jobs of this channel stay in the Redis of ``redis_url``, so the scheduler can promote them
        atomically: the backend of the channel is a Redis without its own ``url``, or with one that reaches the same
        server and database. The scheduler holds the due jobs of any other channel in place (see HeldTasks)."""
        if not self.routed():
            return True
        name = self.backend_name_for(channel)
        if not self.is_redis_backend(name):
            return False
        return not self._backends.get(name, {}).get("url") or self._compare_redis_keyspace(name) == "same"

    def channels_of_another_redis(self):
        """The served channels whose jobs are in another Redis than the one of ``redis_url``, the only one that the workers
        read: ``[(channel, backend, address)]``. A Redis that could not be compared is left out: a warning has said so."""
        elsewhere = []
        for channel, _ in self.redis_channel_entries:
            name = self.backend_name_for(channel)
            if self._backends.get(name, {}).get("url") and self._compare_redis_keyspace(name) == "other":
                elsewhere.append((channel, name, redis_address(self.backend_adapter(name).config.redis_url)))
        return elsewhere

    def _compare_redis_keyspace(self, name):
        """The URLs are compared first. A URL written differently for the same keyspace (localhost instead of 127.0.0.1)
        is recognised by a short-lived probe key, written through the primary connection and read through the one of the
        backend. The answer is "same", "other" or, if the probe cannot run (for example an ACL that refuses its key),
        "unknown": only the jobs of this backend are held then."""
        target = self.backend_adapter(name).config
        if _redis_server(target.redis_url) == _redis_server(self.redis_url):
            return "same"
        answer, until = self._keyspace_probes.get(name, ("unknown", 0.0))
        if time.monotonic() < until:
            return answer
        answer = self._probe_keyspace(name, target)
        self._keyspace_probes[name] = answer, time.monotonic() + KEYSPACE_PROBE_TTL
        return answer

    def _probe_keyspace(self, name, target):
        token = secrets.token_hex(16)
        key = f"{keyspace.PROBE_PREFIX}{token}"
        pool = self.redis_pool
        try:
            pool.call("SET", key, token, "PX", 10_000)
        except RedisCommandError as error:
            return self._unknown_keyspace(name, error)
        try:
            return "same" if target.redis_pool.call("GET", key) == token else "other"
        except RedisError as error:
            return self._unknown_keyspace(name, error)
        finally:
            try:
                pool.call("DEL", key)
            except RedisError:
                pass  # it expires

    def _unknown_keyspace(self, name, error):
        self.logger.warning(
            "SolidJobs could not compare the keyspace of Redis backend %s with the primary one through a %s* key "
            "(%s: %s); the due jobs of this backend are held, and the comparison is repeated after %d s. If this backend is "
            "another Redis, this server does not run its jobs",
            name, keyspace.PROBE_PREFIX, type(error).__name__, error, KEYSPACE_PROBE_TTL)
        return "unknown"

    @property
    def redis_pool(self):
        if self._redis_pool is None:
            self._redis_pool = GatewayPool(self._gateway_path(), reopen=None if self.gateway_socket else self._gateway_path)
        return self._redis_pool

    def _gateway_path(self):
        if self.gateway_socket:
            return self.gateway_socket
        return (self.gateway_provider or gateway.ensure)(self.redis_url, self.ruby_command)

    @property
    def warm_pool(self):
        return dict(self._warm_pool)

    @warm_pool.setter
    def warm_pool(self, options):
        self._warm_pool = warm_supervisor.normalize(dict(options))

    @property
    def execution_default_mode(self):
        return self._execution_default_mode

    @execution_default_mode.setter
    def execution_default_mode(self, mode):
        if mode not in ("native", "warm"):
            raise ValueError("execution_default_mode must be 'native' or 'warm'")
        self._execution_default_mode = mode

    def configure_execution(self, default_mode=None, registry=None, warm_pool=None):
        if default_mode is not None:
            self.execution_default_mode = default_mode
        for name, mode in (registry or {}).items():
            if mode not in ("native", "warm"):
                raise ValueError(f"registry mode for {name!r} must be 'native' or 'warm'")
            self.execution_registry[str(name)] = mode
        if warm_pool is not None:
            self.warm_pool = {**self._warm_pool, **warm_pool}
        return self

    @property
    def warm_client(self):
        if self._warm_client is None:
            if not self.warm_socket:
                return None
            options = self._warm_pool
            self._warm_client = WarmClient(self.warm_socket, options["serializer"], options["job_timeout"],
                                           int(options["max_message_bytes"]))
        return self._warm_client

    def close(self):
        if self._warm_client is not None:
            self._warm_client.close()
            self._warm_client = None
        if self._redis_pool is not None:
            self._redis_pool.close()
            self._redis_pool = None
        self._close_adapters()
        return self

    def _close_adapters(self):
        adapters, self._adapters = self._adapters, {}
        self._keyspace_probes.clear()
        for adapter in adapters.values():
            adapter.close()

    @property
    def channels(self):
        return [name for name, _ in self._channels]

    @channels.setter
    def channels(self, values):
        self._channels = _normalize_channels(values)

    @property
    def channel_entries(self):
        return list(self._channels)

    @property
    def channel_order(self):
        return self._channel_order

    @channel_order.setter
    def channel_order(self, mode):
        if mode not in CHANNEL_ORDERS:
            raise ValueError("channel_order must be 'priority', 'weighted', or 'shuffle'")
        self._channel_order = mode

    @property
    def max_crashes(self):
        """How many times a job comes back after its server has ended while it was running. After one more, it goes to the
        discarded tasks. None: each time."""
        return self._max_crashes

    @max_crashes.setter
    def max_crashes(self, number):
        if number is not None and (type(number) is not int or number < 0):
            raise ValueError("max_crashes must be None or an integer that is not negative")
        self._max_crashes = number

    @property
    def default_task_options(self):
        return dict(self._default_task_options)

    @default_task_options.setter
    def default_task_options(self, options):
        self._default_task_options = {**DEFAULT_TASK_OPTIONS, **stringify_keys(options)}

    def on(self, event, callback):
        self._callbacks.setdefault(event, []).append(callback)
        return self

    def fire(self, event, *arguments):
        for callback in self._callbacks.get(event, ()):
            callback(*arguments)

    def __repr__(self):
        return f"<Blueprint concurrency={self.concurrency} channels={self.channels!r}>"

    def snapshot(self, for_warm_worker=False):
        """JSON string a subinterpreter (or warm worker process) uses to rebuild an equivalent configuration.

        A warm worker runs jobs locally and imports only ``warm_requires``; engines import ``requires``.
        """
        return json.dumps({
            "redis_url": self.redis_url,
            # Without a channel in Redis, a server only starts the sidecar when a job needs it.
            "gateway_socket": self._gateway_path() if self.redis_channel_entries else self.gateway_socket,
            "ruby_command": self.ruby_command,
            "concurrency": self.concurrency,
            "channels": self._channels,
            "backend": self.backend,
            "url": self.url,
            "backends": self._backends,
            "channel_backends": self._channel_backends,
            "channel_order": self._channel_order,
            "reliable_fetch": self.reliable_fetch,
            "default_task_options": self._default_task_options,
            "on_complex_arguments": self.on_complex_arguments,
            "poll_interval_average": self.poll_interval_average,
            "shutdown_timeout": self.shutdown_timeout,
            "discarded_limit": self.discarded_limit,
            "discarded_retention": self.discarded_retention,
            "retry_base_delay": self.retry_base_delay,
            "retry_max_delay": self.retry_max_delay,
            "max_crashes": self.max_crashes,
            "mixed": bool(self.engine_channel_entries),
            "publish_interceptors": self.publish_interceptors.export(),
            "execute_interceptors": self.execute_interceptors.export(),
            "identity": self.identity,
            "instrumenter": class_path(type(self.instrumenter)),
            "requires": list(self.warm_requires if for_warm_worker else self.requires),
            "execution_default_mode": self._execution_default_mode,
            "execution_registry": self.execution_registry,
            "warm_pool": self._warm_pool,
            "warm_socket": None if for_warm_worker else self.warm_socket,
            "log_level": self.logger.getEffectiveLevel(),
        })

    @classmethod
    def from_snapshot(cls, raw):
        data = json.loads(raw)
        config = cls(
            redis_url=data["redis_url"], concurrency=data["concurrency"],
            channels=data["channels"], gateway_socket=data["gateway_socket"],
        )
        config.channel_order = data["channel_order"]
        config.ruby_command = tuple(data["ruby_command"])
        for name in ("backend", "url", "backends", "channel_backends", "reliable_fetch", "on_complex_arguments",
                     "poll_interval_average", "shutdown_timeout", "discarded_limit", "discarded_retention",
                     "retry_base_delay", "retry_max_delay", "max_crashes", "mixed"):
            setattr(config, name, data[name])
        config.default_task_options = data["default_task_options"]
        config.identity = data["identity"]
        config.requires = data["requires"]
        config.execution_default_mode = data["execution_default_mode"]
        config.execution_registry = data["execution_registry"]
        config.warm_pool = data["warm_pool"]
        config.warm_socket = data["warm_socket"]
        config.logger.setLevel(data["log_level"])
        for module in config.requires:
            importlib.import_module(module)
        config.publish_interceptors.import_(data["publish_interceptors"])
        config.execute_interceptors.import_(data["execute_interceptors"])
        try:
            config.instrumenter = constantize(data["instrumenter"])()
        except Exception as error:
            raise ConfigurationError(f"instrumenter must be a no-argument class: {error}") from error
        return config
