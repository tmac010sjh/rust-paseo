"""Bounded, dependency-free WS text transport for isolated Paseo contract probes."""

import asyncio
import base64
import hashlib
import secrets
import struct
from urllib.parse import urlsplit

MAX_MESSAGE = 16 * 1024 * 1024


class WebSocketError(RuntimeError):
    """Only fixed error codes; never put socket frames or credentials in errors."""


def local_endpoint(endpoint):
    try:
        url = urlsplit(endpoint)
        port = url.port
        if (url.scheme != "ws" or url.hostname != "127.0.0.1"
                or type(port) is not int or not 0 < port <= 65535 or port == 6767
                or url.username is not None or url.password is not None
                or url.path != "/ws" or url.query or url.fragment
                or any(ord(char) < 33 or ord(char) > 126 for char in endpoint)):
            raise ValueError
    except (TypeError, ValueError, AttributeError):
        raise WebSocketError("unsafe_endpoint") from None
    return url.hostname, port


class LocalWebSocket:
    def __init__(self, reader, writer):
        self.reader = reader
        self.writer = writer
        self.closed = False

    @classmethod
    async def connect(cls, endpoint):
        host, port = local_endpoint(endpoint)
        writer = None
        try:
            async with asyncio.timeout(5):
                reader, writer = await asyncio.open_connection(host, port, limit=16 * 1024)
                key = base64.b64encode(secrets.token_bytes(16)).decode("ascii")
                writer.write((
                    "GET /ws HTTP/1.1\r\n"
                    f"Host: {host}:{port}\r\n"
                    "Upgrade: websocket\r\nConnection: Upgrade\r\n"
                    f"Sec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n"
                ).encode("ascii"))
                await writer.drain()
                header = await reader.readuntil(b"\r\n\r\n")
                lines = header.decode("latin1").split("\r\n")
                if lines[0].split(" ")[:2] != ["HTTP/1.1", "101"]:
                    raise WebSocketError("handshake_rejected")
                headers = {}
                for line in lines[1:-2]:
                    name, separator, value = line.partition(":")
                    name = name.lower()
                    if not separator or name in headers:
                        raise WebSocketError("handshake_invalid")
                    headers[name] = value.strip()
                expected = base64.b64encode(hashlib.sha1(
                    (key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").encode("ascii")
                ).digest()).decode("ascii")
                if (headers.get("sec-websocket-accept") != expected
                        or headers.get("upgrade", "").lower() != "websocket"
                        or "upgrade" not in [part.strip().lower() for part in
                                             headers.get("connection", "").split(",")]
                        or "sec-websocket-extensions" in headers
                        or "sec-websocket-protocol" in headers):
                    raise WebSocketError("handshake_invalid")
                return cls(reader, writer)
        except BaseException:
            if writer is not None:
                await cls(reader, writer).close()
            raise

    async def _send(self, opcode, payload=b""):
        if self.closed:
            raise WebSocketError("socket_closed")
        if len(payload) > MAX_MESSAGE or (opcode >= 8 and len(payload) > 125):
            raise WebSocketError("frame_too_large")
        mask = secrets.token_bytes(4)
        masked = bytes(value ^ mask[index % 4] for index, value in enumerate(payload))
        length = len(payload)
        if length < 126:
            prefix = bytes((0x80 | opcode, 0x80 | length))
        elif length <= 0xFFFF:
            prefix = bytes((0x80 | opcode, 0xFE)) + struct.pack("!H", length)
        else:
            prefix = bytes((0x80 | opcode, 0xFF)) + struct.pack("!Q", length)
        # One write per complete frame; concurrent RPC/pong writers cannot interleave.
        self.writer.write(prefix + mask + masked)
        await self.writer.drain()

    async def send_text(self, text):
        await self._send(0x1, text.encode("utf-8"))

    async def _frame(self):
        first, second = await self.reader.readexactly(2)
        final, opcode = bool(first & 0x80), first & 0x0F
        if first & 0x70 or second & 0x80:
            raise WebSocketError("invalid_frame_flags")
        if opcode not in (0, 1, 8, 9, 10):
            raise WebSocketError("unsupported_frame")
        length = second & 0x7F
        if opcode >= 8 and (not final or length > 125):
            raise WebSocketError("invalid_control_frame")
        if length == 126:
            length = struct.unpack("!H", await self.reader.readexactly(2))[0]
            if length < 126:
                raise WebSocketError("invalid_frame_length")
        elif length == 127:
            length = struct.unpack("!Q", await self.reader.readexactly(8))[0]
            if length < 65536:
                raise WebSocketError("invalid_frame_length")
        if length > MAX_MESSAGE:
            raise WebSocketError("frame_too_large")
        return final, opcode, await self.reader.readexactly(length)

    async def receive_text(self):
        fragments = []
        size = 0
        fragmented = False
        while not self.closed:
            final, opcode, payload = await self._frame()
            if opcode == 8:
                if len(payload) == 1:
                    raise WebSocketError("invalid_close_frame")
                if payload:
                    code = struct.unpack("!H", payload[:2])[0]
                    if not (code in (1000, 1001, 1002, 1003, 1007, 1008, 1009, 1010,
                                     1011, 1012, 1013, 1014) or 3000 <= code <= 4999):
                        raise WebSocketError("invalid_close_frame")
                    try:
                        payload[2:].decode("utf-8")
                    except UnicodeError:
                        raise WebSocketError("invalid_close_frame") from None
                await self._send(8, payload)
                self.closed = True
                raise WebSocketError("peer_closed")
            if opcode == 9:
                await self._send(10, payload)
                continue
            if opcode == 10:
                continue
            if (opcode == 0 and not fragmented) or (opcode == 1 and fragmented):
                raise WebSocketError("invalid_fragment")
            fragments.append(payload)
            size += len(payload)
            if size > MAX_MESSAGE:
                raise WebSocketError("message_too_large")
            if final:
                try:
                    return b"".join(fragments).decode("utf-8")
                except UnicodeError:
                    raise WebSocketError("invalid_text") from None
            fragmented = True
        raise WebSocketError("socket_closed")

    async def close(self):
        try:
            if not self.closed:
                async with asyncio.timeout(1):
                    await self._send(8)
        except (ConnectionError, OSError, RuntimeError, asyncio.TimeoutError):
            pass
        finally:
            self.closed = True
            self.writer.close()
            try:
                async with asyncio.timeout(1):
                    await self.writer.wait_closed()
            except (ConnectionError, OSError, asyncio.TimeoutError):
                pass
