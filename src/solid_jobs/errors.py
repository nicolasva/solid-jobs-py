class Error(Exception):
    pass


class InvalidJobError(Error, ValueError):
    pass


class InvalidArgumentError(InvalidJobError):
    pass


class ConfigurationError(Error):
    pass


class ExecutionHalt(Error):
    pass


class NoCapturedTask(Error):
    pass


class NotSupported(Error):
    """The backend of a channel cannot do what is asked, see ``backend.supports(capability)``."""


class RedisError(Error):
    """``outcome_unknown`` is true when the command had left and its reply never came: Redis may have run it.

    A write is then not sent again by itself, only the application knows whether it may run twice.
    """

    def __init__(self, message="", outcome_unknown=False):
        super().__init__(message)
        self.outcome_unknown = outcome_unknown


class RedisConnectionError(RedisError):
    pass


class RedisCommandError(RedisError):
    pass


class RedisProtocolError(RedisError):
    """The replies do not fit the commands."""


class GatewayError(RedisConnectionError):
    """The solid-redis sidecar could not be started or has died."""


class WarmPoolError(Error):
    """The Warm IPC Pool is unavailable or misbehaved; the job counts as a failed attempt."""


class WarmExecutionError(Error):
    """A job raised inside a warm worker process."""

    def __init__(self, message, remote_class=None):
        super().__init__(message)
        self.remote_class = remote_class
