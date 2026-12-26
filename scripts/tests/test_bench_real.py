"""W4.2 real-adapter regressions: no production endpoint, home or model calls."""

import asyncio
import base64
import hashlib
import json
from pathlib import Path
import struct
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from benchlib.process import spawn_owned
from benchlib.real import (PaseoSession, ProbeTarget, operation_request, run_probe,
                           validate_cli, validate_rpc)
from benchlib.websocket import LocalWebSocket, WebSocketError, local_endpoint


class MemoryWriter:
    def __init__(self):
        self.output = bytearray()
        self.closed = False

    def write(self, data):
        self.output.extend(data)

    async def drain(self):
        pass

    def close(self):
        self.closed = True

    async def wait_closed(self):
        pass


def frame(payload=b"", opcode=1, final=True):
    first = (0x80 if final else 0) | opcode
    if len(payload) < 126:
        return bytes((first, len(payload))) + payload
    if len(payload) < 65536:
        return bytes((first, 126)) + struct.pack("!H", len(payload)) + payload
    return bytes((first, 127)) + struct.pack("!Q", len(payload)) + payload


def memory_socket(data=b""):
    reader = asyncio.StreamReader()
    reader.feed_data(data)
    reader.feed_eof()
    return LocalWebSocket(reader, MemoryWriter())


def reply(request, kind="project.list.response", **payload):
    return {"type": "session", "message": {
        "type": kind, "payload": {"requestId": request["message"]["requestId"], **payload}}}


class FakeSocket:
    def __init__(self):
        self.incoming = asyncio.Queue()
        self.sent = asyncio.Queue()
        self.closed = False

    async def receive_text(self):
        item = await self.incoming.get()
        if isinstance(item, BaseException):
            raise item
        return json.dumps(item)

    async def send_text(self, text):
        self.sent.put_nowait(json.loads(text))

    async def close(self):
        self.closed = True


class WebSocketTests(unittest.IsolatedAsyncioTestCase):
    async def test_only_explicit_owned_loopback_endpoints(self):
        self.assertEqual(local_endpoint("ws://127.0.0.1:12345/ws"), ("127.0.0.1", 12345))
        for endpoint in ("ws://127.0.0.1:6767/ws", "ws://127.0.0.1:0/ws",
                         "ws://localhost:12345/ws", "ws://192.0.2.1:12345/ws",
                         "wss://127.0.0.1:12345/ws", "ws://127.0.0.1:65536/ws",
                         "ws://user@127.0.0.1:12345/ws", "ws://127.0.0.1:12345/other",
                         "ws://127.0.0.1:12345/ws?token=synthetic", None,
                         "ws://127.0.0.1:12345/ws\r\nInjected: value"):
            with self.subTest(endpoint=endpoint), self.assertRaises(WebSocketError):
                local_endpoint(endpoint)

    async def test_fragmented_utf8_with_interleaved_ping(self):
        data = "你好".encode()
        socket = memory_socket(frame(data[:2], final=False) + frame(b"ping", opcode=9)
                               + frame(data[2:], opcode=0))
        self.assertEqual(await socket.receive_text(), "你好")
        pong = socket.writer.output
        self.assertEqual(pong[0], 0x8A)
        self.assertTrue(pong[1] & 0x80)
        mask = pong[2:6]
        self.assertEqual(bytes(value ^ mask[i % 4] for i, value in enumerate(pong[6:])), b"ping")
        await socket.close()
        self.assertTrue(socket.writer.closed)

    async def test_extended_lengths_and_client_masking(self):
        for length in (0, 125, 126, 65535, 65536):
            with self.subTest(length=length):
                socket = memory_socket(frame(b"x" * length))
                self.assertEqual(await socket.receive_text(), "x" * length)
                await socket.send_text("x" * length)
                output = socket.writer.output
                self.assertEqual(output[0], 0x81)
                self.assertTrue(output[1] & 0x80)
                offset = 2 if length < 126 else (4 if length < 65536 else 10)
                mask = output[offset:offset + 4]
                self.assertEqual(bytes(value ^ mask[i % 4]
                                       for i, value in enumerate(output[offset + 4:])), b"x" * length)
                await socket.close()

    async def test_malformed_or_oversized_frames_fail_without_success(self):
        cases = [b"\xc1\x00", b"\x81\x80", b"\x89\x7e", b"\x09\x00",
                 frame(b"orphan", opcode=0), frame(b"a", final=False) + frame(b"b"),
                 b"\x81\x7e\x00\x01x", b"\x81\x7f" + struct.pack("!Q", 100),
                 b"\x81\x7f" + struct.pack("!Q", 16 * 1024 * 1024 + 1),
                 frame(b"binary", opcode=2), frame(b"\xff"), frame(b"x", opcode=8),
                 frame(struct.pack("!H", 1005), opcode=8)]
        for data in cases:
            with self.subTest(data=data), self.assertRaises(WebSocketError):
                await memory_socket(data).receive_text()

    async def test_aggregate_message_size_is_bounded(self):
        socket = memory_socket(frame(b"xxx", final=False) + frame(b"yyy", opcode=0))
        with patch("benchlib.websocket.MAX_MESSAGE", 5), self.assertRaisesRegex(
                WebSocketError, "message_too_large"):
            await socket.receive_text()

    async def test_peer_close_still_releases_writer(self):
        socket = memory_socket(frame(struct.pack("!H", 1000), opcode=8))
        with self.assertRaisesRegex(WebSocketError, "peer_closed"):
            await socket.receive_text()
        await socket.close()
        self.assertTrue(socket.writer.closed)
        self.assertEqual(socket.writer.output[0], 0x88)

    async def test_real_http_upgrade_validation_and_rejection_cleanup(self):
        handlers = set()
        errors = []
        connections = []
        mode = ["valid"]

        async def serve(reader, writer):
            task = asyncio.current_task()
            handlers.add(task)
            try:
                header = await reader.readuntil(b"\r\n\r\n")
                fields = dict(line.split(b": ", 1) for line in header.split(b"\r\n")[1:] if b": " in line)
                key = fields[b"Sec-WebSocket-Key"]
                accept = base64.b64encode(hashlib.sha1(key + b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11").digest())
                upgrade = b"Upgrade: websocket\r\n" if mode[0] != "missing_upgrade" else b""
                if mode[0] == "wrong_accept":
                    accept = b"incorrect"
                writer.write(b"HTTP/1.1 101 Switching Protocols\r\n" + upgrade
                             + b"Connection: keep-alive, Upgrade\r\nSec-WebSocket-Accept: "
                             + accept + b"\r\n\r\n" + frame(b"ready"))
                await writer.drain()
                await reader.read()  # Each rejected/cancelled connection must reach EOF.
                connections.append("closed")
            except BaseException as error:
                errors.append(type(error).__name__)
            finally:
                writer.close()
                await writer.wait_closed()
                handlers.discard(task)

        server = await asyncio.start_server(serve, "127.0.0.1", 0)
        try:
            port = server.sockets[0].getsockname()[1]
            self.assertNotEqual(port, 6767)
            endpoint = f"ws://127.0.0.1:{port}/ws"
            socket = await LocalWebSocket.connect(endpoint)
            self.assertEqual(await socket.receive_text(), "ready")
            await socket.close()
            for value in ("missing_upgrade", "wrong_accept"):
                mode[0] = value
                with self.assertRaises(WebSocketError):
                    await LocalWebSocket.connect(endpoint)
        finally:
            server.close()
            await server.wait_closed()
            await asyncio.wait_for(asyncio.gather(*tuple(handlers)), 2)
        self.assertFalse(errors)
        self.assertEqual(len(connections), 3)

    async def test_cancellation_while_waiting_for_http_upgrade_closes_socket(self):
        reader, writer = asyncio.StreamReader(), MemoryWriter()
        with patch("benchlib.websocket.asyncio.open_connection", return_value=(reader, writer)):
            task = asyncio.create_task(LocalWebSocket.connect("ws://127.0.0.1:12345/ws"))
            await asyncio.sleep(0)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
        self.assertTrue(writer.closed)


class SessionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.socket = FakeSocket()
        self.session = PaseoSession(self.socket, "agent", max_pending=2, max_events=1)

    async def asyncTearDown(self):
        await self.session.close()

    async def test_requests_can_complete_out_of_order(self):
        first = asyncio.create_task(self.session.request({"type": "project.list.request"}))
        second = asyncio.create_task(self.session.request({"type": "project.list.request"}))
        requests = [await self.socket.sent.get(), await self.socket.sent.get()]
        for index in (1, 0):
            self.socket.incoming.put_nowait(reply(requests[index], marker=index))
        self.assertEqual((await first)["marker"], 0)
        self.assertEqual((await second)["marker"], 1)
        self.assertFalse(self.session.pending)

    async def test_rpc_error_wrong_response_and_payload_error_are_failures(self):
        for kind, extra in (("rpc_error", {}), ("fetch_agent_response", {}),
                            ("project.list.response", {"error": "synthetic"})):
            task = asyncio.create_task(self.session.request({"type": "project.list.request"}))
            request = await self.socket.sent.get()
            self.socket.incoming.put_nowait(reply(request, kind, **extra))
            with self.assertRaises(WebSocketError):
                await task
        self.assertFalse(self.session.pending)

    async def test_pending_limit_and_deadline_include_blocked_send(self):
        tasks = [asyncio.create_task(self.session.request({"type": "project.list.request"}, timeout=0.04))
                 for _ in range(2)]
        requests = [await self.socket.sent.get(), await self.socket.sent.get()]
        with self.assertRaisesRegex(WebSocketError, "pending_queue_full"):
            await self.session.request({"type": "project.list.request"})
        results = await asyncio.gather(*tasks, return_exceptions=True)
        self.assertTrue(all(isinstance(result, asyncio.TimeoutError) for result in results))
        self.assertFalse(self.session.pending)
        # A late response to a timed-out request must not satisfy a later one.
        next_task = asyncio.create_task(self.session.request({"type": "project.list.request"}))
        next_request = await self.socket.sent.get()
        self.socket.incoming.put_nowait(reply(requests[0], marker="late"))
        self.socket.incoming.put_nowait(reply(next_request, marker="current"))
        self.assertEqual((await next_task)["marker"], "current")
        async def blocked_send(_):
            await asyncio.sleep(2)

        with patch.object(self.socket, "send_text", side_effect=blocked_send):
            with self.assertRaises(asyncio.TimeoutError):
                await self.session.request({"type": "project.list.request"}, timeout=0.01)
        self.assertFalse(self.session.pending)

    async def test_eof_wakes_both_stream_consumer_and_pending_rpc(self):
        consumer = asyncio.create_task(self.session.next_event())
        request = asyncio.create_task(self.session.request({"type": "project.list.request"}))
        await self.socket.sent.get()
        self.socket.incoming.put_nowait(EOFError())
        results = await asyncio.wait_for(asyncio.gather(consumer, request, return_exceptions=True), 1)
        self.assertTrue(all(isinstance(result, WebSocketError) for result in results))
        await self.session.reader_task
        self.assertTrue(self.socket.closed)

    def stream(self, agent="agent", sequence=1):
        return {"type": "session", "message": {"type": "agent_stream", "payload": {
            "agentId": agent, "seq": sequence, "event": {"type": "timeline", "item": {
                "type": "plugin", "kind": "bench-delta", "data": {"seq": sequence, "payload": "x" * 128}}}}}}

    async def test_stream_agent_identity_and_bounded_queue(self):
        self.socket.incoming.put_nowait(self.stream())
        event = await asyncio.wait_for(self.session.next_event(), 1)
        self.assertEqual(event, {"seq": 1, "wire_seq": 1, "payload": "x" * 128})
        self.socket.incoming.put_nowait(self.stream(sequence=2))
        self.socket.incoming.put_nowait(self.stream(sequence=3))
        await asyncio.wait_for(self.session.reader_task, 1)
        self.assertEqual(self.session.failed, "stream_queue_full")
        with self.assertRaises(WebSocketError):
            await self.session.next_event()

    async def test_wrong_agent_and_malformed_frames_fail_closed(self):
        for message in (self.stream(agent="wrong"), {"type": "session", "message": []}, [],
                        {"type": "session", "message": {"type": "agent.timeline.error", "payload": {}}}):
            socket = FakeSocket()
            session = PaseoSession(socket, "agent")
            try:
                socket.incoming.put_nowait(message)
                with self.assertRaises(WebSocketError):
                    await asyncio.wait_for(session.next_event(), 1)
            finally:
                await session.close()
            self.assertTrue(socket.closed)

    async def test_cancelled_rpc_does_not_leak_pending_or_cross_request_ids(self):
        task = asyncio.create_task(self.session.request({"type": "project.list.request"}))
        await self.socket.sent.get()
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertFalse(self.session.pending)

    async def test_auth_rejection_and_cancellation_close_handshake_socket(self):
        for cancel in (False, True):
            socket = FakeSocket()
            with patch("benchlib.real.LocalWebSocket.connect", return_value=socket):
                task = asyncio.create_task(PaseoSession.connect("ws://127.0.0.1:12345/ws", "synthetic"))
                hello = await socket.sent.get()
                self.assertTrue(hello["capabilities"]["plugin_timeline_items"])
                if cancel:
                    task.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await task
                else:
                    socket.incoming.put_nowait({"type": "hello.rejected", "reason": "incorrect_password"})
                    with self.assertRaisesRegex(WebSocketError, "auth_rejected"):
                        await task
            self.assertTrue(socket.closed)

    async def test_auth_requires_server_info_and_limits_unrelated_frames(self):
        for accepted in (False, True):
            socket = FakeSocket()
            with patch("benchlib.real.LocalWebSocket.connect", return_value=socket):
                task = asyncio.create_task(PaseoSession.connect("ws://127.0.0.1:12345/ws", "synthetic"))
                await socket.sent.get()
                if accepted:
                    socket.incoming.put_nowait({"type": "session", "message": {
                        "type": "status", "payload": {"status": "server_info"}}})
                    session = await task
                    await session.close()
                else:
                    for _ in range(16):
                        socket.incoming.put_nowait({"type": "session", "message": {
                            "type": "status", "payload": {"status": "other"}}})
                    with self.assertRaisesRegex(WebSocketError, "server_info_missing"):
                        await task
            self.assertTrue(socket.closed)


class ContentTests(unittest.TestCase):
    def test_parseable_empty_and_wrong_identity_outputs_are_rejected(self):
        for operation in ("inspect", "logs", "project_ls", "workspace_ls"):
            self.assertIn("type", operation_request(operation, "agent"))
            with self.subTest(operation=operation):
                with self.assertRaises(WebSocketError):
                    validate_rpc(operation, {}, "agent")
                with self.assertRaises(WebSocketError):
                    validate_cli(operation, {} if operation in ("inspect", "logs") else [],
                                 {"projects": [{"projectId": "p"}], "entries": [{"id": "w"}]}, "agent")
        with self.assertRaises(WebSocketError):
            validate_rpc("inspect", {"agent": {"id": "wrong"}}, "agent")
        with self.assertRaises(WebSocketError):
            validate_cli("inspect", {"Id": "wrong"}, {}, "agent")
        for rows in ([None] * 3, [{"item": {"data": None}}] * 3):
            with self.assertRaises(WebSocketError):
                validate_rpc("logs", {"agentId": "agent", "entries": rows}, "agent")
        with self.assertRaises(WebSocketError):
            validate_cli("project_ls", [{"projectId": None}, {"projectId": "p"}],
                         {"projects": [{"projectId": "p"}]}, "agent")


class TargetCleanupTests(unittest.IsolatedAsyncioTestCase):
    async def fake_spawn(self, argv, root, env, *, stdin=asyncio.subprocess.DEVNULL, tree_clock=None):
        child = await spawn_owned([sys.executable, "-B", "-c", self.source], root, env,
                                  stdin=stdin, tree_clock=tree_clock)
        self.children.append(child)
        self.started.set()
        return child

    async def asyncSetUp(self):
        self.children = []
        self.started = asyncio.Event()

    async def assert_clean(self, target):
        self.assertFalse(target.root.exists())
        self.assertTrue(all(child.returncode is not None for child in self.children))
        self.assertTrue(all(not Path("/proc", str(child.pid)).exists() for child in self.children))

    async def test_start_failure_reaps_owned_daemon_and_temp_root(self):
        self.source = "import time; print('not-json', flush=True); time.sleep(30)"
        target = ProbeTarget("rust")
        with patch("benchlib.real.spawn_owned", self.fake_spawn), patch.object(
                target, "rust_binary", return_value=Path(sys.executable)):
            with self.assertRaises(ValueError):
                await run_probe(target)
        await self.assert_clean(target)

    async def test_untrusted_ready_home_is_rejected_before_credential_read(self):
        self.source = ("import json,time; print(json.dumps({'event':'listening', "
                       "'endpoint':'ws://127.0.0.1:12345/ws','home':'/home/ubuntu/.paseo'}), "
                       "flush=True); time.sleep(30)")
        target = ProbeTarget("node")
        with patch("benchlib.real.spawn_owned", self.fake_spawn):
            with self.assertRaisesRegex(WebSocketError, "unsafe_daemon_home"):
                await run_probe(target)
        await self.assert_clean(target)

    async def test_cancel_before_ready_reaps_daemon_and_temp_root(self):
        self.source = "import time; time.sleep(30)"
        target = ProbeTarget("rust")
        with patch("benchlib.real.spawn_owned", self.fake_spawn), patch.object(
                target, "rust_binary", return_value=Path(sys.executable)):
            task = asyncio.create_task(run_probe(target))
            await self.started.wait()
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
        await self.assert_clean(target)


if __name__ == "__main__":
    unittest.main()
