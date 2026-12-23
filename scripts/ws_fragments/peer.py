"""Single-connection, loopback-only WebSocket peer for the fragment probe."""

import asyncio
import base64
import hashlib
import struct
from contextlib import asynccontextmanager

from benchlib.websocket import LocalWebSocket

CONT, TEXT, CLOSE, PING, PONG = 0, 1, 8, 9, 10
GUID = b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


def check(condition, message):
    if not condition:
        raise AssertionError(message)


def frame(opcode, payload, *, final=True):
    first = opcode | (0x80 if final else 0)
    size = len(payload)
    if size < 126:
        return bytes((first, size)) + payload
    if size <= 65535:
        return struct.pack("!BBH", first, 126, size) + payload
    return struct.pack("!BBQ", first, 127, size) + payload


class Peer:
    def __init__(self, reader, writer):
        self.reader = reader
        self.writer = writer

    async def upgrade(self):
        request = await self.reader.readuntil(b"\r\n\r\n")
        lines = request.split(b"\r\n")
        check(lines[0] == b"GET /ws HTTP/1.1", "wrong upgrade path")
        headers = {}
        for line in lines[1:-2]:
            name, value = line.split(b":", 1)
            headers[name.lower()] = value.strip()
        check(headers[b"upgrade"].lower() == b"websocket"
              and headers[b"connection"].lower() == b"upgrade"
              and headers[b"sec-websocket-version"] == b"13", "invalid upgrade")
        key = headers[b"sec-websocket-key"]
        accept = base64.b64encode(hashlib.sha1(key + GUID).digest())
        self.writer.write(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n"
                          b"Connection: Upgrade\r\nSec-WebSocket-Accept: " + accept + b"\r\n\r\n")
        await self.writer.drain()

    async def expect_control(self, opcode, payload):
        first, second = await self.reader.readexactly(2)
        check(first == 0x80 | opcode and second == 0x80 | len(payload),
              f"expected masked final control frame {opcode}")
        mask = await self.reader.readexactly(4)
        data = await self.reader.readexactly(len(payload))
        decoded = bytes(value ^ mask[i % 4] for i, value in enumerate(data))
        check(decoded == payload, f"wrong payload for control frame {opcode}")


@asynccontextmanager
async def loopback_pair():
    """Own the upgrade task and both sockets, even on a failed assertion."""
    peer = None

    def accept(reader, writer):
        nonlocal peer
        if peer is not None:
            writer.close()
            return
        peer = Peer(reader, writer)
        tasks.create_task(peer.upgrade())

    async with asyncio.TaskGroup() as tasks:
        server = await asyncio.start_server(accept, "127.0.0.1", 0, backlog=1)
        async with server:
            listener, = server.sockets
            port = listener.getsockname()[1]
            check(port != 6767, "reserved port")
            try:
                client = await LocalWebSocket.connect(f"ws://127.0.0.1:{port}/ws")
                server.close()
                client_socket = client.writer.get_extra_info("socket")
                try:
                    yield client, peer
                finally:
                    async with asyncio.timeout(2):
                        await client.close()
                        await client.writer.wait_closed()
                check(client.closed and client_socket.fileno() == -1, "client still open")
                check(await peer.reader.read(1) == b"", "unexpected data before client EOF")
            finally:
                if peer is not None:
                    sock = peer.writer.get_extra_info("socket")
                    peer.writer.close()
                    async with asyncio.timeout(2):
                        await peer.writer.wait_closed()
                    check(sock.fileno() == -1, "peer still open")
    check(listener.fileno() == -1, "listener still open")
