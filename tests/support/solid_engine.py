"""A real solid-engine-server on its own Unix socket (set SOLID_ENGINE_BIN)."""
import os
import shutil
import signal
import subprocess
import tempfile
import time
import unittest

BIN = os.environ.get("SOLID_ENGINE_BIN")
needs_engine = unittest.skipUnless(BIN and os.access(BIN, os.X_OK), "SOLID_ENGINE_BIN not set")


class SolidEngineServer:
    def __init__(self, durable=False):
        """``durable``: jobs survive the end of the server."""
        self.directory = tempfile.mkdtemp(prefix="solid-engine-test-")
        self.socket = os.path.join(self.directory, "engine.sock")
        self.file = os.path.join(self.directory, "marks")
        self.config = os.path.join(self.directory, "engine.toml")
        open(self.file, "w").close()
        data = os.path.join(self.directory, "data")
        storage = f'[storage]\ndurability = "strict"\ndata_dir = "{data}"\n' if durable else ""
        with open(self.config, "w") as file:
            file.write(f'[server]\nunix_socket = "{self.socket}"\ntcp_addr = "127.0.0.1:0"\n{storage}')
        self.boot()

    @property
    def url(self):
        return f"unix://{self.socket}"

    def marks(self):
        """The lines that the Marked jobs have written."""
        with open(self.file) as file:
            return file.read().split()

    def boot(self):
        if os.path.exists(self.socket):
            os.unlink(self.socket)
        self.process = subprocess.Popen([BIN, "--config", self.config], stdin=subprocess.DEVNULL,
                                        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        for _ in range(100):
            if os.path.exists(self.socket):
                return
            time.sleep(0.05)
        raise RuntimeError("solid-engine-server did not start")

    def end(self, number=signal.SIGTERM):
        if self.process.poll() is None:
            self.process.send_signal(number)
            self.process.wait(10)

    def close(self):
        self.end()
        shutil.rmtree(self.directory, ignore_errors=True)
