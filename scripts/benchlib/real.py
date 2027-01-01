"""Real WS/CLI *contract probes*, not a high-concurrency benchmark adapter.

PRD rp-4b-high-concurrency-bench §9: plugin timeline appends exercise durable
fanout, not active mock Provider streams. Never select this target implicitly
for the formal benchmark or claim performance acceptance from its results.
"""

import asyncio
import json
import os
from pathlib import Path
import shutil
import stat
import tempfile
import uuid

from .model import OPERATIONS
from .process import isolated_env, run_owned, spawn_owned, stop_child
from .websocket import LocalWebSocket, WebSocketError, local_endpoint

UPSTREAM_ROOT = Path("/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli")
UPSTREAM_CLI = UPSTREAM_ROOT / "bin/paseo"
NODE_WORKER = Path(__file__).resolve().parents[1] / "bench_node_target.mjs"
DEFAULT_TARGET = Path("/home/ubuntu/ws/project/rust-paseo/target/wt-rp-4b-high-concurrency-bench")
REPLIES = {
    "send_agent_message_request": "send_agent_message_response",
    "cancel_agent_request": "cancel_agent_response",
    "agent.create.request": "agent.create.response",
    "workspace.create.request": "workspace.create.response",
    "agent.timeline.append.request": "agent.timeline.append.response",
    "agent.timeline.set_subscription.request": "agent.timeline.set_subscription.response",
    "fetch_agent_timeline_request": "fetch_agent_timeline_response",
    "fetch_agent_request": "fetch_agent_response",
    "project.list.request": "project.list.response",
    "fetch_workspaces_request": "fetch_workspaces_response",
    "daemon.clients.list.request": "daemon.clients.list.response",
}


class PaseoSession:
    def __init__(self, socket, agent_id=None, max_pending=256, max_events=128):
        self.socket = socket
        self.agent_id = agent_id
        self.pending = {}
        self.events = asyncio.Queue(maxsize=max_events)
        self.counter = 0
        self.failed = None
        self.wire_capture = None
        self.reader_task = asyncio.create_task(self._read_loop())
        self.max_pending = max_pending

    @classmethod
    async def connect(cls, endpoint, token):
        socket = await LocalWebSocket.connect(endpoint)
        try:
            async with asyncio.timeout(5):
                await socket.send_text(json.dumps({
                    "type": "hello", "clientId": f"bench-{uuid.uuid4().hex}",
                    "clientType": "cli", "protocolVersion": 1,
                    "auth": {"kind": "localCredential", "token": token},
                    "capabilities": {"all_providers": True,
                                     "selective_agent_timeline": True,
                                     "plugin_timeline_items": True},
                }, separators=(",", ":")))
                for _ in range(16):
                    value = json.loads(await socket.receive_text())
                    if not isinstance(value, dict):
                        raise WebSocketError("invalid_hello")
                    if value.get("type") == "hello.rejected":
                        raise WebSocketError("auth_rejected")
                    inner = value.get("message") if value.get("type") == "session" else None
                    if (isinstance(inner, dict) and inner.get("type") == "status"
                            and isinstance(inner.get("payload"), dict)
                            and inner["payload"].get("status") == "server_info"):
                        return cls(socket)
                raise WebSocketError("server_info_missing")
        except BaseException:
            await socket.close()
            raise

    def _event(self, payload):
        if self.agent_id is None or payload.get("agentId") != self.agent_id:
            raise WebSocketError("unexpected_stream_agent")
        event = payload.get("event")
        if not isinstance(event, dict) or event.get("type") != "timeline":
            raise WebSocketError("invalid_stream_event")
        item = event.get("item")
        if (not isinstance(item, dict) or item.get("type") != "plugin"
                or item.get("kind") != "bench-delta" or not isinstance(item.get("data"), dict)):
            raise WebSocketError("invalid_stream_item")
        data = item["data"]
        if (type(payload.get("seq")) is not int or payload["seq"] < 1
                or type(data.get("seq")) is not int or data["seq"] < 1
                or not isinstance(data.get("payload"), str)):
            raise WebSocketError("invalid_stream_sequence")
        try:
            self.events.put_nowait({"seq": data["seq"], "wire_seq": payload["seq"],
                                    "payload": data["payload"]})
        except asyncio.QueueFull:
            raise WebSocketError("stream_queue_full") from None

    async def _read_loop(self):
        try:
            while True:
                text = await self.socket.receive_text()
                if self.wire_capture is not None and len(self.wire_capture) < 200:
                    self.wire_capture.append(text)
                message = json.loads(text)
                if not isinstance(message, dict):
                    raise WebSocketError("invalid_session_frame")
                if message.get("type") != "session":
                    continue
                inner = message.get("message")
                if not isinstance(inner, dict) or not isinstance(inner.get("payload"), dict):
                    raise WebSocketError("invalid_session_frame")
                payload = inner["payload"]
                if inner.get("type") in ("agent.timeline.error", "agent.timeline.replacement"):
                    raise WebSocketError("timeline_invalidated")
                if inner.get("type") == "agent_stream":
                    self._event(payload)
                    continue
                request_id = payload.get("requestId")
                if not isinstance(request_id, str) or request_id not in self.pending:
                    continue  # Late replies and unrelated asynchronous notifications.
                future, expected = self.pending[request_id]
                if future.done():
                    continue
                if inner.get("type") == "rpc_error" or payload.get("error") is not None:
                    future.set_exception(WebSocketError("rpc_error"))
                elif inner.get("type") != expected:
                    future.set_exception(WebSocketError("unexpected_response_type"))
                else:
                    future.set_result(payload)
        except asyncio.CancelledError:
            raise
        except WebSocketError as error:
            self.failed = str(error)
        except (ConnectionError, OSError, EOFError, ValueError, TypeError):
            self.failed = "session_read_failed"
        finally:
            self.failed = self.failed or "session_closed"
            for future, _ in tuple(self.pending.values()):
                if not future.done():
                    future.set_exception(WebSocketError(self.failed))
            if not self.events.full():
                self.events.put_nowait(None)  # Wake a blocked stream consumer on EOF/failure.
            await self.socket.close()

    async def request(self, request, timeout=5):
        if self.failed is not None:
            raise WebSocketError(self.failed)
        if len(self.pending) >= self.max_pending:
            raise WebSocketError("pending_queue_full")
        if request.get("type") not in REPLIES:
            raise WebSocketError("unsupported_probe_request")
        self.counter += 1
        request = dict(request, requestId=f"bench-{self.counter}")
        future = asyncio.get_running_loop().create_future()
        self.pending[request["requestId"]] = (future, REPLIES[request["type"]])
        try:
            async with asyncio.timeout(timeout):
                await self.socket.send_text(json.dumps({"type": "session", "message": request},
                                                       separators=(",", ":")))
                return await future
        finally:
            self.pending.pop(request["requestId"], None)
            if not future.done():
                future.cancel()
            elif not future.cancelled():
                future.exception()

    async def next_event(self):
        if self.failed is not None:
            raise WebSocketError(self.failed)
        event = await self.events.get()
        if event is None or self.failed is not None:
            raise WebSocketError(self.failed or "session_closed")
        return event

    async def close(self):
        self.reader_task.cancel()
        await asyncio.gather(self.reader_task, return_exceptions=True)
        await self.socket.close()


def operation_request(operation, agent_id):
    return {
        "logs": {"type": "fetch_agent_timeline_request", "agentId": agent_id,
                 "direction": "tail", "limit": 20, "projection": "projected"},
        "inspect": {"type": "fetch_agent_request", "agentId": agent_id},
        "project_ls": {"type": "project.list.request"},
        "workspace_ls": {"type": "fetch_workspaces_request", "filter": {}},
    }[operation]


def validate_rpc(operation, payload, agent_id, count=3):
    """Validate content, not just a successful requestId echo or parseable JSON."""
    if operation == "inspect":
        agent = payload.get("agent")
        valid = isinstance(agent, dict) and agent.get("id") == agent_id
    elif operation == "logs":
        rows = payload.get("entries")
        valid = (payload.get("agentId") == agent_id and isinstance(rows, list)
                 and len(rows) == count
                 and all(isinstance(row, dict) and isinstance(row.get("item"), dict)
                         and isinstance(row["item"].get("data"), dict) for row in rows)
                 and [row["item"]["data"].get("seq") for row in rows] == list(range(1, count + 1)))
    else:
        key = "projects" if operation == "project_ls" else "entries"
        rows = payload.get(key)
        id_key = "projectId" if operation == "project_ls" else "id"
        valid = (isinstance(rows, list) and bool(rows)
                 and all(isinstance(row, dict) and isinstance(row.get(id_key), str)
                         and row[id_key] for row in rows))
    if not valid:
        raise WebSocketError("invalid_rpc_content")


def validate_cli(operation, data, rpc, agent_id):
    if operation == "inspect":
        valid = isinstance(data, dict) and data.get("Id") == agent_id
    elif operation == "logs":
        valid = (isinstance(data, dict) and data.get("agentId") == agent_id
                 and data.get("items") == [row["item"] for row in rpc["entries"]])
    else:
        rpc_key = "projects" if operation == "project_ls" else "entries"
        rpc_id = "projectId" if operation == "project_ls" else "id"
        cli_id = "projectId" if operation == "project_ls" else "workspaceId"
        valid = (isinstance(data, list)
                 and all(isinstance(row, dict) and isinstance(row.get(cli_id), str) for row in data)
                 and sorted(row[cli_id] for row in data) == sorted(row[rpc_id] for row in rpc[rpc_key]))
    if not valid:
        raise WebSocketError("invalid_cli_content")


class ProbeTarget:
    measurement_kind = "paseo_adapter_probe"

    def __init__(self, backend, rust_executable=None):
        self.rust_executable = Path(rust_executable).resolve() if rust_executable else None
        if backend not in ("rust", "node"):
            raise ValueError("invalid_probe_backend")
        self.backend = backend
        self.root = self.home = self.env = self.process = self.pid = None
        self.endpoint = self.token = self.control = self.agent_id = None
        self.sessions = []
        self.drain_task = None

    def rust_binary(self, name):
        # One explicit target only: never silently benchmark a stale/debug binary.
        target = Path(os.environ.get("CARGO_TARGET_DIR", DEFAULT_TARGET))
        binary = self.rust_executable or target / "release" / name
        if not binary.is_file() or not os.access(binary, os.X_OK):
            raise WebSocketError("rust_release_binary_missing")
        return binary.resolve()

    @property
    def cli_binary(self):
        if self.backend == "rust":
            return self.rust_binary("rust-paseo")
        if not UPSTREAM_CLI.is_file():
            raise WebSocketError("node_cli_missing")
        return UPSTREAM_CLI

    def provider_arguments(self):
        return []

    def daemon_arguments(self):
        if self.rust_executable:
            return [str(self.rust_binary("rust-paseo")), "--home", str(self.home),
                    "daemon", "start", "--foreground", "--listen", "127.0.0.1:0", "--json"]
        return [str(self.rust_binary("paseo-daemon")), "--home", str(self.home),
                "--listen", "127.0.0.1:0", "--worker-threads", "4", *self.provider_arguments()]

    async def prepare(self):
        pass

    async def start(self):
        self.root = Path(tempfile.mkdtemp(prefix=f"paseo-{self.backend}-probe-"))
        (self.root / ".bench-owned").write_text("adapter probe only\n")
        self.env = isolated_env(self.root)
        self.home = self.root / "paseo"
        await self.prepare()
        if self.backend == "rust":
            argv = self.daemon_arguments()
        else:
            node = shutil.which("node")
            if node is None:
                raise WebSocketError("node_missing")
            argv = [node, str(NODE_WORKER), "--root", str(self.root)]
        self.process = await spawn_owned(
            argv, self.root, self.env, tree_clock=getattr(self, 'tree_clock', None),
            stdin=(asyncio.subprocess.PIPE if self.backend == "node" else asyncio.subprocess.DEVNULL))
        self.pid = self.process.pid
        line = await asyncio.wait_for(self.process.stdout.readline(), 25)
        if self.backend == "rust" and self.rust_executable and line.strip() == b'{':
            line += await asyncio.wait_for(self.process.stdout.readuntil(b'\n}\n'), 10)
        ready = json.loads(line)
        if self.backend == "rust" and self.rust_executable:
            if (not isinstance(ready, dict) or ready.get('action') != 'started'
                    or ready.get('pid') != self.pid or ready.get('home') != str(self.home)
                    or not os.path.samefile(f'/proc/{self.pid}/exe', self.rust_executable)):
                raise WebSocketError('invalid_release_process')
            ready = {'event': 'listening', 'address': ready.get('listen')}
        if not isinstance(ready, dict) or ready.get("event") != "listening":
            raise WebSocketError("invalid_daemon_ready")
        if self.backend == "rust":
            self.endpoint = f"ws://{ready.get('address')}/ws"
        else:
            self.endpoint = ready.get("endpoint")
            raw_home = ready.get("home")
            if not isinstance(raw_home, str):
                raise WebSocketError("unsafe_daemon_home")
            self.home = Path(raw_home).resolve()
        if not self.home.is_relative_to(self.root) or self.home == self.root:
            raise WebSocketError("unsafe_daemon_home")
        local_endpoint(self.endpoint)
        self.env["PASEO_HOME"] = str(self.home)
        credential = self.home / "local-credential"
        metadata = credential.lstat()
        if not stat.S_ISREG(metadata.st_mode) or metadata.st_size > 256:
            raise WebSocketError("invalid_credential_file")
        self.token = credential.read_text().strip()
        if len(self.token) != 43 or not all(c.isascii() and (c.isalnum() or c in "-_")
                                           for c in self.token):
            raise WebSocketError("invalid_credential")
        record = self.home / "paseo.pid"
        if record.exists():
            instance = json.loads(record.read_text())
            # Lifecycle publish_ready stores host:port; older probe/Node records
            # use a WS URL. Both must name this exact owned listener and PID.
            if (instance.get("pid") != self.pid or instance.get("listen") not in
                    (self.endpoint, self.endpoint.removeprefix("ws://").removesuffix("/ws"))):
                raise WebSocketError("unexpected_instance_record")
        else:
            descriptor = os.open(record, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
            with os.fdopen(descriptor, "w") as file:
                json.dump({"pid": self.pid, "listen": self.endpoint}, file)
        if self.backend == "rust":
            self.drain_task = asyncio.create_task(self._drain_stdout())
        self.control = await PaseoSession.connect(self.endpoint, self.token)
        workspace = await self.control.request({
            "type": "workspace.create.request",
            "source": {"kind": "directory", "path": str(self.root)},
        }, timeout=10)
        workspace_id = workspace.get("workspace", {}).get("id")
        if not isinstance(workspace_id, str) or not workspace_id:
            raise WebSocketError("workspace_create_failed")
        await self.create_agents(workspace_id)

    async def create_agents(self, workspace_id):
        self.agent_id = str(uuid.uuid4())
        provider = "claude" if self.backend == "node" else "pi"
        response = await self.control.request({
            "type": "agent.create.request", "agentId": self.agent_id,
            "config": {"provider": provider, "cwd": str(self.root)}, "labels": {},
            "workspaceId": workspace_id,
        }, timeout=10)
        if response.get("agent", {}).get("id") != self.agent_id:
            raise WebSocketError("agent_create_failed")

    async def _drain_stdout(self):
        while await self.process.stdout.read(4096):
            pass  # Do not save daemon diagnostics or credentials.

    async def connect(self):
        session = await PaseoSession.connect(self.endpoint, self.token)
        self.sessions.append(session)
        session.agent_id = self.agent_id
        response = await session.request({"type": "agent.timeline.set_subscription.request",
                                          "agentIds": [self.agent_id]})
        if response.get("agentIds") != [self.agent_id]:
            raise WebSocketError("invalid_subscription")
        return session

    async def append(self, sequence):
        if self.backend == "node":
            self.process.stdin.write((json.dumps({"agentId": self.agent_id, "seq": sequence}) + "\n").encode())
            await self.process.stdin.drain()
            reply = json.loads(await asyncio.wait_for(self.process.stdout.readline(), 5))
            if not isinstance(reply, dict) or reply.get("event") != "appended":
                raise WebSocketError("node_injection_failed")
            return {"seq": reply.get("seq")}
        return await self.control.request({
            "type": "agent.timeline.append.request", "agentId": self.agent_id,
            "item": {"type": "plugin", "id": f"bench-stream-{sequence}",
                     "kind": "bench-delta", "version": 1,
                     "data": {"seq": sequence, "payload": "x" * 128}},
        })

    async def cli(self, operation):
        command = {
            "logs": ["logs", self.agent_id, "--json", "--tail", "20"],
            "inspect": ["inspect", self.agent_id, "--json"],
            "project_ls": ["project", "ls", "--json"],
            "workspace_ls": ["workspace", "ls", "--json"],
        }[operation]
        prefix = (["--host", self.endpoint] if self.backend == "node"
                  else ["--home", str(self.home)])
        stdout = await asyncio.wait_for(run_owned(
            [str(self.cli_binary), *prefix, *command], self.root, self.env), 10)
        return json.loads(stdout)

    async def version(self):
        stdout = await asyncio.wait_for(run_owned(
            [str(self.cli_binary), "--version"], self.root, self.env), 10)
        # Return only a sanity check, not arbitrary executable output.
        expected = b"0.18.2" if self.backend == "node" else b"rust-paseo"
        if expected not in stdout or len(stdout) > 200:
            raise WebSocketError("invalid_version_response")

    async def _stop_processes(self):
        if self.control:
            await self.control.close()
        await asyncio.gather(*(session.close() for session in self.sessions), return_exceptions=True)
        if self.process:
            await stop_child(self.process)
        if self.drain_task:
            self.drain_task.cancel()
            await asyncio.gather(self.drain_task, return_exceptions=True)
        self.token = None

    async def stop(self):
        # A provider may still be publishing its last diagnostics after the
        # leader exits. Let the owner verify shutdown before removing its cwd.
        await self._stop_processes()
        if self.root:
            shutil.rmtree(self.root)


async def run_probe(target):
    try:
        await target.start()
        sessions = [await target.connect() for _ in range(2)]
        await target.version()
        sequences = []
        for sequence in range(1, 4):
            response = await target.append(sequence)
            wire_seq = response.get("seq")
            if type(wire_seq) is not int or wire_seq < 1 or (sequences and wire_seq != sequences[-1] + 1):
                raise WebSocketError("invalid_append_sequence")
            sequences.append(wire_seq)
            for session in sessions:
                event = await asyncio.wait_for(session.next_event(), 5)
                if event != {"seq": sequence, "wire_seq": wire_seq, "payload": "x" * 128}:
                    raise WebSocketError("invalid_stream_content")
        for operation in OPERATIONS:
            for session in sessions:
                payload = await session.request(operation_request(operation, target.agent_id))
                validate_rpc(operation, payload, target.agent_id)
            data = await target.cli(operation)
            validate_cli(operation, data, payload, target.agent_id)
        if target.process.returncode is not None:
            raise WebSocketError("daemon_exited")
        report = {
            "backend": target.backend, "passed": True,
            "stream_injection": ("upstream_test_manager_over_owned_stdio" if target.backend == "node"
                                 else "agent.timeline.append.request"),
            "checks": {"authenticated_sessions": 3, "idle_agents": 1, "subscriptions": 2,
                       "timeline_appends": 3, "stream_deliveries": 6,
                       "validated_rpcs": 8, "validated_cli_commands": 4, "version_checked": True},
        }
    finally:
        await target.stop()
    report["cleanup"] = {"daemon_reaped": target.process.returncode is not None,
                         "temporary_root_removed": not target.root.exists()}
    if not all(report["cleanup"].values()):
        raise WebSocketError("cleanup_failed")
    return report
