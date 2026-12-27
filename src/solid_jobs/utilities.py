import hashlib
import importlib
import json
import select
import socket
import time

from .errors import InvalidArgumentError, RedisCommandError


def stringify_keys(value):
    if isinstance(value, dict):
        return {str(key): stringify_keys(nested) for key, nested in value.items()}
    if isinstance(value, (list, tuple)):
        return [stringify_keys(nested) for nested in value]
    return value


def dump_json(value):
    """The JSON of a job.

    Half of a surrogate pair is refused: SolidRedis would replace it, and the scripts of Redis could not read its escape.
    """
    text = json.dumps(value, separators=(",", ":"), ensure_ascii=False)
    if not text.isascii():
        try:
            text.encode("utf-8")
        except UnicodeEncodeError as error:
            raise InvalidArgumentError(f"a text of the job is not valid Unicode: {error.reason}") from None
    return text


def readable_text(value):
    """``value`` as a text that ``dump_json`` accepts. File names and messages can hold what is not valid Unicode."""
    return str(value).encode("utf-8", "replace").decode("utf-8")


def load_object(text):
    """The object of a JSON text, empty if there is none."""
    try:
        value = json.loads(text)
    except (TypeError, ValueError, RecursionError):
        return {}
    return value if isinstance(value, dict) else {}


def class_path(cls):
    return f"{cls.__module__}.{cls.__qualname__}"


def constantize(name):
    """Resolve ``package.module.Class`` (or ``module:Class.Nested``) to an object."""
    if ":" in name:
        module_name, _, attribute = name.partition(":")
        target = importlib.import_module(module_name)
        for part in attribute.split("."):
            target = getattr(target, part)
        return target
    parts = name.split(".")
    for split in range(len(parts) - 1, 0, -1):
        try:
            target = importlib.import_module(".".join(parts[:split]))
        except ModuleNotFoundError as error:
            if error.name and not ".".join(parts[:split]).startswith(error.name):
                raise
            continue
        try:
            for part in parts[split:]:
                target = getattr(target, part)
        except AttributeError:
            continue
        return target
    raise NameError(f"Cannot resolve {name!r}")


def is_silent(connection, timeout):
    """True when a socket has nothing to read, not even its end. ``timeout`` is its own one, which is set again.

    On macOS, poll and kqueue take 0.3 ms to say so when they may not wait.
    """
    try:
        return not select.select([connection], [], [], 0)[0]
    except (OSError, ValueError):  # its descriptor is above 1023, or it is closed
        pass
    try:
        connection.settimeout(0)
        try:
            connection.recv(1, socket.MSG_PEEK)
        except BlockingIOError:
            return True
        finally:
            connection.settimeout(timeout)
    except OSError:
        pass
    return False


def realtime_milliseconds():
    return time.time_ns() // 1_000_000


def sha1(value):
    return hashlib.sha1(value if isinstance(value, bytes) else value.encode("utf-8")).hexdigest()


def run_script(pool, script, sha, keys, *arguments, **options):
    """EVALSHA with an EVAL fallback when the server does not know the script yet.

    For the options, see ``GatewayPool.execute``.
    """
    try:
        return pool.execute(["EVALSHA", sha, len(keys), *keys, *arguments], **options)
    except RedisCommandError as error:
        if "NOSCRIPT" not in str(error):
            raise
        return pool.execute(["EVAL", script, len(keys), *keys, *arguments], **options)


def scan(pool, pattern):
    cursor, found = "0", []
    while True:
        cursor, batch = pool.call("SCAN", cursor, "MATCH", pattern, "COUNT", 100)
        found.extend(batch)
        if cursor == "0":
            return found


def pairs(flat):
    flat = flat or []
    return list(zip(flat[0::2], flat[1::2]))
