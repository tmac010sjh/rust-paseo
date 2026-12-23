"""Delay two real server frames without synthesizing, sorting or dropping data."""
import asyncio
from contextlib import asynccontextmanager, contextmanager
import json
import socket

from benchlib.websocket import MAX_MESSAGE, WebSocketError, local_endpoint


@contextmanager
def listener(home):
    # A private CLI discovery record. Leave the daemon's real record untouched.
    private = home.parent / "follower"
    private.mkdir(mode=0o700)
    path = private / "gate.sock"
    with socket.socket(socket.AF_UNIX) as sock:
        sock.setblocking(False)
        sock.bind(str(path))
        sock.listen(1)
        (private / "paseo.pid").write_text(json.dumps({"listen": f"unix://{path}"}))
        (private / "local-credential").symlink_to(home / "local-credential")
        yield sock, private


async def copy_bytes(reader, writer):
    while chunk := await reader.read(65536):
        writer.write(chunk)
        await writer.drain()
    writer.write_eof()


async def server_frame(reader):
    # The local daemon emits complete, unmasked WS text frames for these tiny RPCs.
    header = await reader.readexactly(2)
    opcode, size = header
    if opcode not in (0x81, 0x89, 0x8a) or size >= 128:
        raise WebSocketError("unexpected_server_frame")
    if size >= 126:
        ext = await reader.readexactly(2 if size == 126 else 8)
        header += ext
        size = int.from_bytes(ext, "big")
    if size > MAX_MESSAGE:
        raise WebSocketError("oversize_server_frame")
    data = await reader.readexactly(size)
    message = json.loads(data).get("message", {}) if opcode == 0x81 else {}
    return header + data, message


class Gate:
    def __init__(self, reader, writer, tasks):
        self.reader, self.writer, self.tasks = reader, writer, tasks

    @asynccontextmanager
    async def hold(self, kind):
        """Forward through the preceding frame; expose overlap on this CLI socket."""
        timeline = []
        for _ in range(128):
            raw, message = await server_frame(self.reader)
            if message.get("type") == "agent_stream":
                payload = message["payload"]
                if payload["event"]["type"] == "timeline":
                    timeline.append(payload)
            if message.get("type") == kind:
                yield message["payload"], timeline
                self.writer.write(raw)
                await self.writer.drain()
                return
            self.writer.write(raw)
            await self.writer.drain()
        raise WebSocketError("boundary_response_missing")

    def resume(self):
        self.tasks.append(asyncio.create_task(copy_bytes(self.reader, self.writer)))


@asynccontextmanager
async def bridge(sock, endpoint):
    conn, _ = await asyncio.get_running_loop().sock_accept(sock)
    client, to_cli = await asyncio.open_unix_connection(sock=conn)
    writers, tasks = [to_cli], []
    try:
        server, to_daemon = await asyncio.open_connection(*local_endpoint(endpoint))
        writers.append(to_daemon)
        # Client traffic, including the handshake, is opaque and forwarded as-is.
        tasks.append(asyncio.create_task(copy_bytes(client, to_daemon)))
        to_cli.write(await server.readuntil(b"\r\n\r\n"))
        await to_cli.drain()
        yield Gate(server, to_cli, tasks)
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        for writer in writers:
            writer.close()
        await asyncio.gather(*(w.wait_closed() for w in writers), return_exceptions=True)
