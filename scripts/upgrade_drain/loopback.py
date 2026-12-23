"""Private foreground daemons and a connection-pinning loopback TCP switch."""
import asyncio
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass
import json
import os
from pathlib import Path
import signal

from benchlib.process import isolated_env, spawn_owned, stop_child
from benchlib.websocket import local_endpoint


class DrillError(Exception):
    """Only constant, non-sensitive reason codes go into the report."""


def require(condition, reason):
    if not condition:
        raise DrillError(reason)


@dataclass
class Daemon:
    name: str
    process: asyncio.subprocess.Process
    endpoint: str
    server_id: str
    version: str | None = None

    @contextmanager
    def paused(self):
        # The kernel still accepts TCP. A port-only readiness check would pass.
        self.process.send_signal(signal.SIGSTOP)
        try:
            yield
        finally:
            if self.process.returncode is None:
                self.process.send_signal(signal.SIGCONT)

    async def retire(self):
        require(self.process.returncode is None, "premature_daemon_exit")
        async with asyncio.timeout(3):
            await stop_child(self.process)
        require(self.process.returncode == 0, "unclean_daemon_exit")


@asynccontextmanager
async def launch(binary: Path, root: Path, token, exits):
    root.mkdir(mode=0o700)
    env = isolated_env(root)
    env["PATH"] = str(root / "empty-bin")  # No provider executables or inherited credentials.
    home = root / "paseo"
    (home / "config.json").write_text('{"daemon":{"relay":{"enabled":false}}}')
    credential = home / "local-credential"
    credential.touch(mode=0o600)
    credential.write_text(token)
    child = await spawn_owned([binary, "--home", home, "daemon", "start", "--foreground",
                               "--listen", "127.0.0.1:0", "--json"], root, env)
    try:
        async with asyncio.timeout(8):
            line = await child.stdout.readline()
            if line.strip() == b"{":
                line += await child.stdout.readuntil(b"\n}\n")
        ready = json.loads(line)
        record = json.loads((home / "paseo.pid").read_text())
        require(ready.get("action") == "started" and ready.get("home") == str(home)
                and ready.get("pid") == record["pid"] == child.pid
                and os.path.samefile(f"/proc/{child.pid}/exe", binary)
                and ready.get("listen") == record["listen"], "daemon_identity")
        endpoint = f'ws://{record["listen"]}/ws'
        local_endpoint(endpoint)  # Includes the production port exclusion.
        server_id = record["serverId"]
        require(isinstance(server_id, str) and server_id, "missing_server_id")
        yield Daemon(root.name, child, endpoint, server_id)
    finally:
        if child.returncode is None:
            async with asyncio.timeout(3):
                await stop_child(child)
        exits[root.name] = child.returncode


async def copy_stream(reader, writer):
    while chunk := await reader.read(65536):
        writer.write(chunk)
        await writer.drain()
    writer.write_eof()


class Router:
    def __init__(self, old):
        self.target = old
        self.tunnels = {}
        self.accepted = {"old": 0, "candidate": 0}
        self.errors = 0

    def accept(self, reader, writer):
        # Snapshot synchronously, before either the connect or the first read.
        target = self.target
        self.accepted[target.name] += 1
        task = asyncio.create_task(self.forward(reader, writer, target))
        self.tunnels[task] = target

        def finished(task):
            writer.close()
            del self.tunnels[task]
            if not task.cancelled() and task.exception() is not None:
                self.errors += 1

        task.add_done_callback(finished)

    async def forward(self, reader, writer, target):
        async with asyncio.timeout(2):
            back_reader, back_writer = await asyncio.open_connection(*local_endpoint(target.endpoint))
        try:
            async with asyncio.TaskGroup() as tasks:
                tasks.create_task(copy_stream(reader, back_writer))
                tasks.create_task(copy_stream(back_reader, writer))
        finally:
            back_writer.close()
            await back_writer.wait_closed()

    async def wait_count(self, target, expected):
        async with asyncio.timeout(2):
            while sum(item is target for item in self.tunnels.values()) != expected:
                await asyncio.sleep(0.005)

    async def __aenter__(self):
        self.listener = await asyncio.start_server(self.accept, "127.0.0.1", 0)
        port = self.listener.sockets[0].getsockname()[1]
        self.endpoint = f"ws://127.0.0.1:{port}/ws"
        local_endpoint(self.endpoint)
        return self

    async def __aexit__(self, *exc):
        self.listener.close()
        async with asyncio.timeout(3):
            for task in self.tunnels:
                task.cancel()
            await asyncio.gather(*self.tunnels, return_exceptions=True)
            await self.listener.wait_closed()
