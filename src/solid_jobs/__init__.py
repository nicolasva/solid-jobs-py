"""SolidJobs for Python: task runner on PEP 734 subinterpreters. The jobs are stored in Redis or in SolidEngine.

Redis access goes through the Ruby ``solid-redis`` gem, run as a sidecar. SolidEngine is reached directly.
"""

from . import backends, lab
from .blueprint import Blueprint
from .catalog import (Channel, Claims, Counters, DiscardedTasks, Execution, Executions, HeldTask, HeldTasks, Node, Nodes,
                      PlannedTasks, QuarantinedTask, QuarantinedTasks, RetryingTasks, StoredTask)
from .conductor import Conductor
from .errors import (ConfigurationError, Error, ExecutionHalt, GatewayError, InvalidArgumentError,
                     InvalidJobError, NoCapturedTask, NotSupported, RedisCommandError, RedisConnectionError, RedisError,
                     RedisProtocolError)
from .integrity_check import IntegrityCheck
from .publisher import Publisher
from .settings import config, configure, reset, use_config
from .task import Task
from .version import VERSION

__version__ = VERSION
testing = lab.testing

__all__ = [
    "Blueprint", "Channel", "Claims", "Conductor", "ConfigurationError", "Counters", "DiscardedTasks",
    "Error", "Execution", "ExecutionHalt", "Executions", "GatewayError", "HeldTask", "HeldTasks", "IntegrityCheck",
    "InvalidArgumentError", "InvalidJobError", "NoCapturedTask", "Node", "Nodes", "NotSupported", "PlannedTasks",
    "Publisher", "QuarantinedTask", "QuarantinedTasks", "RedisCommandError", "RedisConnectionError", "RedisError",
    "RedisProtocolError", "RetryingTasks", "StoredTask", "Task", "VERSION", "backends", "config", "configure", "lab",
    "reset", "testing", "use_config",
]
