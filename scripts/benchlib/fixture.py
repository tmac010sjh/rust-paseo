"""Controllable offline TCP/JSONL fixture, explicitly NOT the Paseo wire protocol.

Used to verify the load generator before daemon, WS and CLI dependencies exist.
All endpoints are created here on loopback port 0 under a marked temporary home.
"""

import argparse
import asyncio
import json
from pathlib import Path
import sys

OPERATIONS = ("logs", "inspect", "project_ls", "workspace_ls")


def response(operation, agent):
    if operation == "logs":
        return {"agent": agent, "lines": ["mock delta"] * 20}
    if operation == "inspect":
        return {"agent": agent, "state": "running"}
    if operation == "project_ls":
        return {"projects": [{"id": "bench-project"}]}
    if operation == "workspace_ls":
        return {"workspaces": [{"id": "bench-workspace"}]}
    raise ValueError("unknown_operation")


def encode(value):
    return (json.dumps(value, separators=(",", ":")) + "\n").encode()


def owned_home(value):
    home = Path(value).resolve()
    if not (home / ".bench-owned").is_file():
        raise ValueError("unowned_fixture_home")
    return home


class FixtureServer:
    def __init__(self, agents, stream_hz, payload_bytes, delay=0.0,
                 gap_every=0, fail_operation=None):
        self.agents = agents
        self.stream_hz = stream_hz
        self.payload = "x" * payload_bytes
        self.delay = delay
        self.gap_every = gap_every
        self.fail_operation = fail_operation
        self.subscribers = {}
        self.clients = set()
        self.handlers = set()
        self.sequence = 0
        self.server = None
        self.stream_task = None

    async def start(self):
        self.server = await asyncio.start_server(self.handle, "127.0.0.1", 0)
        port = self.server.sockets[0].getsockname()[1]
        if port == 6767:
            await self.close()
            raise RuntimeError("forbidden_port")
        self.stream_task = asyncio.create_task(self.stream())
        return port

    async def close(self):
        if self.server:
            self.server.close()
            await self.server.wait_closed()
        if self.stream_task:
            self.stream_task.cancel()
            await asyncio.gather(self.stream_task, return_exceptions=True)
        for writer in tuple(self.clients):
            writer.close()
        for task in tuple(self.handlers):
            task.cancel()
        await asyncio.gather(*tuple(self.handlers), return_exceptions=True)

    async def stream(self):
        loop = asyncio.get_running_loop()
        start = loop.time()
        tick = 0
        while True:
            tick += 1
            await asyncio.sleep(max(0, start + tick / self.stream_hz - loop.time()))
            self.sequence += 2 if self.gap_every and tick % self.gap_every == 0 else 1
            for writer, agent in tuple(self.subscribers.items()):
                if writer.is_closing():
                    continue
                # A slow reader cannot create an unbounded server buffer.
                if writer.transport.get_write_buffer_size() > 262_144:
                    writer.close()
                    continue
                writer.write(encode({"event": True, "agent": agent,
                                     "seq": self.sequence, "payload": self.payload}))

    async def handle(self, reader, writer):
        task = asyncio.current_task()
        self.handlers.add(task)
        self.clients.add(writer)
        try:
            while line := await reader.readline():
                message = json.loads(line)
                if message.get("op") == "subscribe":
                    agent = message["agent"]
                    if type(agent) is not int or not 0 <= agent < self.agents:
                        raise ValueError("unknown_agent")
                    self.subscribers[writer] = agent
                    value = {"subscribed": agent}
                else:
                    await asyncio.sleep(self.delay)
                    operation = message["op"]
                    if operation == self.fail_operation:
                        writer.write(encode({"id": message["id"], "error": "injected"}))
                        await writer.drain()
                        continue
                    value = response(operation, message["agent"])
                writer.write(encode({"id": message["id"], "result": value}))
                await writer.drain()
        except (ConnectionError, ValueError, KeyError, asyncio.LimitOverrunError):
            pass
        finally:
            self.subscribers.pop(writer, None)
            self.clients.discard(writer)
            self.handlers.discard(task)
            writer.close()
            try:
                await writer.wait_closed()
            except ConnectionError:
                pass


async def serve(args):
    home = owned_home(args.home)
    server = FixtureServer(args.agents, args.stream_hz, args.payload_bytes,
                           args.delay, args.gap_every, args.fail_operation)
    try:
        port = await server.start()
        manifest = {"port": port, "transport": "fixture_tcp_jsonl"}
        (home / "fixture-endpoint.json").write_text(json.dumps(manifest))
        print(json.dumps(manifest), flush=True)
        await asyncio.Event().wait()
    finally:
        await server.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="mode", required=True)
    daemon = sub.add_parser("serve")
    daemon.add_argument("--home", required=True)
    daemon.add_argument("--agents", type=int, required=True)
    daemon.add_argument("--stream-hz", type=float, required=True)
    daemon.add_argument("--payload-bytes", type=int, required=True)
    daemon.add_argument("--delay", type=float, default=0)
    daemon.add_argument("--gap-every", type=int, default=0)
    daemon.add_argument("--fail-operation", choices=OPERATIONS)
    args = parser.parse_args()
    try:
        asyncio.run(serve(args))
    except (ValueError, OSError, asyncio.TimeoutError):
        # Never include arbitrary subprocess output or environment in error logs.
        print("fixture_failed", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
