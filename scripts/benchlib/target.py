"""Target/session interfaces and the isolated offline implementation.

Real adapters must implement these interfaces using actual Paseo WS + CLI. The
fixture transport must never be selected as an implicit fallback for either one.
"""

import asyncio
import json
from pathlib import Path
import sys
import tempfile
from typing import Protocol

from .fixture import encode, response
from .process import (isolated_env, run_owned, run_owned_with_lifecycle, spawn_owned,
                      stop_child)

FIXTURE = Path(__file__).with_name("fixture.py").resolve()
FIXTURE_CLI = Path(__file__).with_name("fixture_cli.py").resolve()


class Session(Protocol):
    async def request(self, operation: str, agent: int): ...
    async def next_event(self): ...
    async def close(self): ...


class Target(Protocol):
    pid: int
    backend: str
    measurement_kind: str

    async def start(self, config): ...
    async def connect(self, agent: int) -> Session: ...
    async def cli(self, operation: str, agent: int): ...
    async def cold_start(self): ...
    async def stop(self): ...


class FixtureSession:
    def __init__(self, reader, writer):
        self.reader = reader
        self.writer = writer
        self.pending = {}
        self.sequence = 0
        self.events = asyncio.Queue(maxsize=128)
        self.failed = False
        self.reader_task = asyncio.create_task(self._read())

    async def _read(self):
        try:
            while line := await self.reader.readline():
                message = json.loads(line)
                if message.get("event"):
                    self.events.put_nowait(message)
                else:
                    future = self.pending.get(message["id"])
                    if future is not None and not future.done():
                        if "error" in message:
                            future.set_exception(RuntimeError("target_error"))
                        else:
                            future.set_result(message["result"])
        except (ValueError, KeyError, ConnectionError, asyncio.QueueFull):
            pass
        finally:
            self.failed = True
            for future in self.pending.values():
                if not future.done():
                    future.set_exception(RuntimeError("session_closed"))
            if not self.events.full():
                self.events.put_nowait(None)

    async def request(self, operation, agent):
        if self.failed:
            raise RuntimeError("session_closed")
        self.sequence += 1
        request_id = self.sequence
        future = asyncio.get_running_loop().create_future()
        self.pending[request_id] = future
        try:
            self.writer.write(encode({"id": request_id, "op": operation, "agent": agent}))
            await self.writer.drain()
            result = await future
            expected = {"subscribed": agent} if operation == "subscribe" else response(operation, agent)
            if result != expected:
                raise RuntimeError("invalid_response")
            return result
        finally:
            self.pending.pop(request_id, None)
            if not future.done():
                future.cancel()
            elif not future.cancelled():
                future.exception()  # Drain/connection failure may preempt awaiting it.

    async def next_event(self):
        if self.failed:
            raise RuntimeError("session_closed")
        event = await self.events.get()
        if event is None:
            raise RuntimeError("session_closed")
        return event

    async def close(self):
        self.writer.close()
        self.reader_task.cancel()
        await asyncio.gather(self.reader_task, return_exceptions=True)
        try:
            await self.writer.wait_closed()
        except ConnectionError:
            pass


class FixtureTarget:
    backend = "fixture"
    measurement_kind = "fixture_self_test"
    collect_cli_lifecycle = False

    def __init__(self, delay=0.0, gap_every=0, fail_operation=None):
        self.delay = delay
        self.gap_every = gap_every
        self.fail_operation = fail_operation
        self.temporary = None
        self.process = None
        self.sessions = []
        self.pid = None
        self.cli_lifecycle_reports = []
        self.cli_collector_usages = []
        self.cli_lifecycle_errors = 0
        self.cold_lifecycle_reports = []
        self.cold_collector_usages = []
        self.cold_lifecycle_errors = 0

    async def start(self, config):
        self.temporary = tempfile.TemporaryDirectory(prefix="rust-paseo-bench-")
        self.root = Path(self.temporary.name)
        self.env = isolated_env(self.root)
        self.home = self.root / "paseo"
        (self.home / ".bench-owned").write_text("offline fixture only\n")
        argv = [sys.executable, "-B", str(FIXTURE), "serve", "--home", str(self.home),
                "--agents", str(config.agents), "--stream-hz", str(config.stream_hz),
                "--payload-bytes", str(config.payload_bytes), "--delay", str(self.delay),
                "--gap-every", str(self.gap_every)]
        if self.fail_operation:
            argv.extend(["--fail-operation", self.fail_operation])
        self.process = await spawn_owned(argv, self.root, self.env)
        self.pid = self.process.pid
        line = await asyncio.wait_for(self.process.stdout.readline(), 5.0)
        ready = json.loads(line)
        self.port = ready["port"]
        if (ready.get("transport") != "fixture_tcp_jsonl" or type(self.port) is not int
                or not 0 < self.port <= 65535 or self.port == 6767):
            raise RuntimeError("unsafe_fixture_endpoint")

    async def connect(self, agent):
        reader, writer = await asyncio.open_connection("127.0.0.1", self.port)
        session = FixtureSession(reader, writer)
        self.sessions.append(session)
        await session.request("subscribe", agent)
        return session

    async def cli(self, operation, agent):
        stdout = await run_owned_with_lifecycle(
            self, [sys.executable, "-B", str(FIXTURE_CLI), "--home", str(self.home),
                   "--operation", operation, "--agent", str(agent)], self.root, self.env)
        if json.loads(stdout) != response(operation, agent):
            raise RuntimeError("invalid_cli_response")

    async def cold_start(self):
        stdout = await run_owned_with_lifecycle(
            self, [sys.executable, "-B", str(FIXTURE_CLI), "--version"], self.root, self.env,
            kind='cold')
        if stdout.strip() != b"bench-fixture-v1 (not rust-paseo)":
            raise RuntimeError("invalid_version_response")

    async def stop(self):
        await asyncio.gather(*(session.close() for session in self.sessions),
                             return_exceptions=True)
        if self.process:
            await stop_child(self.process)
        if self.temporary:
            self.temporary.cleanup()
