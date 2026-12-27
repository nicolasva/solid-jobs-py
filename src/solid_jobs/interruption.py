import threading
import time
from collections import deque

from .errors import ExecutionHalt
from .instrumentation import NullInstrumenter, emit


class _Token:
    def __init__(self):
        self.runner = threading.get_ident()
        self.sent = False


class Interruptible:
    """Runs the code of the application, the only place that ``interrupt`` can reach.

    An ExecutionHalt that cut a call to Redis would leave its outcome unknown, and Python cannot mask an asynchronous
    exception. So a token stands for the right to send it: ``run`` lays it down before the code of the application, and
    picks it up afterwards. If it is gone, the exception has come or is on its way, and ``run`` waits for it.
    """

    def __init__(self):
        self._tokens = deque(maxlen=1)

    def run(self, work):
        token = _Token()
        self._tokens.append(token)
        try:
            return work()
        finally:
            try:
                self._tokens.pop()
            except IndexError:
                while not token.sent:
                    time.sleep(0.001)
                for _ in range(3):
                    time.sleep(0)  # it comes here at the latest, unless the application has caught it

    def announce(self, config, event, envelope, **attributes):
        """Emits an event about a job whose result is known.

        Returns False after an interruption: it ends the event, then the worker, but does not give the job back.
        """
        if type(config.instrumenter) is NullInstrumenter:
            return True
        try:
            self.run(lambda: emit(config, event, envelope, **attributes))
        except ExecutionHalt:
            return False
        return True

    def interrupt(self):
        """Raises ExecutionHalt in the code of the application. Returns False when none is running.

        It has to be called from another thread of the same interpreter.
        """
        import ctypes

        try:
            token = self._tokens.pop()
        except IndexError:
            return False
        try:
            ctypes.pythonapi.PyThreadState_SetAsyncExc(ctypes.c_ulong(token.runner), ctypes.py_object(ExecutionHalt))
        finally:
            token.sent = True
        return True
