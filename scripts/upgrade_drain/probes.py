"""Read-only WS probes and monotonic observation windows."""
import asyncio
from contextlib import asynccontextmanager, contextmanager
import json
import re
import time
import uuid

from benchlib.real import PaseoSession
from benchlib.websocket import LocalWebSocket
from upgrade_drain.loopback import DrillError, require


def reason(error):
    return str(error) if isinstance(error, DrillError) else type(error).__name__


class Connection:
    def __init__(self, session):
        self.session = session
        self.session_id = None

    async def read(self):
        # PaseoSession matches requestId and response type and rejects RPC errors.
        payload = await self.session.request({"type": "daemon.clients.list.request",
                                              "includeInternal": True}, timeout=2)
        rows = payload["sessions"]
        require(isinstance(rows, list) and all(type(r["socketCount"]) is int
                and r["socketCount"] >= 0 for r in rows), "bad_socket_counts")
        current = [r for r in rows if r.get("isCurrentSession") is True]
        require(len(current) == 1 and current[0]["socketCount"] == 1, "missing_current_socket")
        sid = current[0]["sessionId"]
        require(isinstance(sid, str) and sid and self.session_id in (None, sid), "session_changed")
        self.session_id = sid
        # Disconnected clients may still be listed during the resume grace period.
        return sum(r["socketCount"] for r in rows) - 1


@asynccontextmanager
async def connect(endpoint, token, expected):
    ws = await LocalWebSocket.connect(endpoint)
    session = None
    try:
        async with asyncio.timeout(2):
            await ws.send_text(json.dumps({
                "type": "hello", "clientId": f"drain-{uuid.uuid4().hex}", "clientType": "cli",
                "protocolVersion": 1, "auth": {"kind": "localCredential", "token": token},
            }))
            frame = json.loads(await ws.receive_text())
            inner = frame["message"]
            info = inner["payload"]
            require(frame["type"] == "session" and inner["type"] == "status"
                    and info["status"] == "server_info" and info["protocolVersion"] == 1,
                    "invalid_hello")
            require(info["serverId"] == expected.server_id, "wrong_backend")
            version = info["version"]
            require(re.fullmatch(r"\d+\.\d+\.\d+[-+.a-zA-Z0-9]*", version)
                    and expected.version in (None, version), "invalid_version")
            expected.version = version
            session = PaseoSession(ws)
        yield Connection(session)
    finally:
        await (session or ws).close()


async def probe(endpoint, token, expected):
    async with connect(endpoint, token, expected) as client:
        return await client.read()


class Samples:
    """One serialized stream; do not let success on another stream mask its outage."""

    def __init__(self):
        self.attempts = self.failures = 0
        self.last = self.down_since = self.first_error = None
        self.max_gap = self.longest = 0.0

    def record(self, start, end, error=None):
        self.attempts += 1
        if self.last is not None:
            self.max_gap = max(self.max_gap, start - self.last)
        self.last = start
        if error is not None:
            self.failures += 1
            self.first_error = self.first_error or error
            if self.down_since is None:
                self.down_since = start
        elif self.down_since is not None:
            self.longest = max(self.longest, end - self.down_since)
            self.down_since = None

    @contextmanager
    def measure(self):
        start = time.monotonic()
        try:
            yield
        except BaseException as error:
            self.record(start, time.monotonic(), reason(error))
            raise
        self.record(start, time.monotonic())

    def report(self, end):
        tail = 0 if self.down_since is None else end - self.down_since
        return {"attempts": self.attempts, "failures": self.failures,
                "first_error": self.first_error, "unrecovered": self.down_since is not None,
                "max_start_gap_ms": round(1000 * self.max_gap, 3),
                "longest_unavailable_ms": round(1000 * max(self.longest, tail), 3)}
