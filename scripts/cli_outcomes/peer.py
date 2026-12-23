"""One real Rust CLI connection to a scripted, loopback-only Paseo endpoint."""

import base64
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import hashlib
from http.client import parse_headers
import json
import socket


AGENT = "00000000-0000-4000-8000-000000000001"
WORKSPACE = "wks_fixture"
GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


def require(condition, reason):
    if not condition:
        raise AssertionError(reason)


def upgrade(stream, conn):
    require(stream.readline(256) == b"GET /ws HTTP/1.1\r\n", "wrong WebSocket path")
    headers = parse_headers(stream)
    require(headers["Upgrade"].lower() == "websocket" and headers["Sec-WebSocket-Version"] == "13",
            "expected WebSocket upgrade")
    challenge = (headers["Sec-WebSocket-Key"] + GUID).encode("ascii")
    accept = base64.b64encode(hashlib.sha1(challenge).digest())
    conn.sendall(b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n"
                 b"Connection: Upgrade\r\nSec-WebSocket-Accept: " + accept + b"\r\n\r\n")


def receive(stream):
    # CLI requests here are small, masked, final text frames.
    first, second = stream.read(2)
    size = second & 127
    require(first == 0x81 and second & 128 and size < 127, "unexpected CLI frame")
    if size == 126:
        size = int.from_bytes(stream.read(2), "big")
    mask = stream.read(4)
    data = stream.read(size)
    require(len(mask) == 4 and len(data) == size, "truncated CLI frame")
    return json.loads(bytes(value ^ mask[i % 4] for i, value in enumerate(data)))


def reply(conn, kind, **payload):
    message = {"type": kind, "payload": payload}
    data = json.dumps({"type": "session", "message": message}).encode()
    size = len(data)
    header = bytes([size]) if size < 126 else b"\x7e" + size.to_bytes(2, "big")
    conn.sendall(b"\x81" + header + data)


def exchange(listener, case, schema, wait, history):
    conn, _ = listener.accept()
    with conn, conn.makefile("rb") as stream:
        conn.settimeout(6)
        upgrade(stream, conn)
        hello = receive(stream)
        require(hello["type"] == "hello" and hello["clientType"] == "cli" and "auth" not in hello,
                "expected isolated CLI hello")
        reply(conn, "status", status="server_info")

        def request(kind):
            frame = receive(stream)
            require(frame["type"] == "session" and frame["message"]["type"] == kind,
                    f"expected {kind}")
            return frame["message"]

        create = request("workspace.create.request")
        cwd = create["source"]["path"]
        reply(conn, "workspace.create.response", requestId=create["requestId"],
              workspace={"id": WORKSPACE, "workspaceDirectory": cwd})
        agent = request("agent.create.request")
        require(agent["config"]["provider"] == "pi" and agent["workspaceId"] == WORKSPACE
                and agent["outputSchema"] == schema and agent["initialPrompt"].startswith(case + "\n")
                and "You must respond with JSON only" in agent["initialPrompt"], "wrong structured request")
        reply(conn, "agent.create.response", requestId=agent["requestId"],
              agent={"id": AGENT, "provider": "pi", "status": "running", "cwd": cwd,
                     "createdAt": "2026-01-01T00:00:00Z", "updatedAt": "2026-01-01T00:00:00Z"})
        finish = request("wait_for_finish_request")
        require(finish["agentId"] == AGENT and finish["timeoutMs"] == 5000, "wrong wait target")
        reply(conn, "wait_for_finish_response", requestId=finish["requestId"], **wait)
        if history is not None:
            fetch = request("fetch_agent_timeline_request")
            require(fetch["agentId"] == AGENT and fetch["direction"] == "tail"
                    and fetch["projection"] == "projected" and fetch["limit"] == 200,
                    "wrong timeline fallback")
            reply(conn, "fetch_agent_timeline_response", requestId=fetch["requestId"],
                  entries=[{"item": {"type": kind, "text": text}} for kind, text in history])
        # Do not close first: an unexpected correction/fetch must fail the test,
        # even when the CLI ultimately prints the same error code.
        require(stream.read(1) in (b"", b"\x88"), "extra RPC after terminal outcome")


@contextmanager
def endpoint(case, schema, wait, history):
    with socket.create_server(("127.0.0.1", 0), backlog=1) as listener:
        port = listener.getsockname()[1]
        require(port != 6767, "reserved port")
        listener.settimeout(6)
        with ThreadPoolExecutor(max_workers=1) as worker:
            result = worker.submit(exchange, listener, case, schema, wait, history)
            yield f"ws://127.0.0.1:{port}/ws"
            result.result()
