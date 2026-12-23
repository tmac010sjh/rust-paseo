"""One owned daemon and one finite offline Pi turn for RP-8V."""
import asyncio
from contextlib import asynccontextmanager
import json
import os
from pathlib import Path
import shutil
import tempfile
import time
import uuid

from benchlib.integrity import atomic_epoch
from benchlib.process import isolated_env, stop_child
from benchlib.real import PaseoSession
from benchlib.websocket import local_endpoint
from cli_history.oracle import compare, require, ws_history
from stream_fences.evidence import stopped_seq


SCRIPTS = Path(__file__).resolve().parents[1]
COUNT = 224
PAYLOAD = 1920
PROMPT = "bench-stream:0"


def expected(marker):
    rows = [("user_message", PROMPT)]
    for seq in range(1, COUNT + 1):
        record = {"agent": 0, "seq": seq, "payload": "x" * PAYLOAD}
        if seq == COUNT:
            record["fence"] = marker
        rows.append(("assistant_message", json.dumps(record, separators=(",", ":"))))
    return rows


class Fixture:
    def __init__(self, binary, root):
        self.root = root
        self.work = root / "work"
        self.work.mkdir()
        self.env = isolated_env(root)
        self.home = root / "paseo"
        (self.home / "config.json").write_text('{"daemon":{"relay":{"enabled":false}}}')
        self.argv = [binary, "--home", self.home]
        self.marker = uuid.uuid4().hex
        self.agent = str(uuid.uuid4())
        # The finite adapter resolves its source module, gate and state beside pi.
        shutil.copyfile(SCRIPTS / "fixtures/bench_pi_peer.py", root / "bench_pi_peer.py")
        peer = root / "pi"
        shutil.copyfile(SCRIPTS / "stream_fences/peer.py", peer)
        peer.chmod(0o700)
        (root / "git").symlink_to("/usr/bin/git")
        self.env.update(PATH=str(root), PI_COMMAND=str(peer), LANG="C.UTF-8")
        (root / "stream-config.json").write_text(json.dumps({
            "agents": 1, "lengths": [COUNT], "markers": [self.marker],
            "stream_hz": 100, "payload_bytes": PAYLOAD,
        }))

    @asynccontextmanager
    async def child(self, *args, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE):
        # Do not lose ownership if a deadline or SIGTERM lands during spawn.
        start = asyncio.create_task(asyncio.create_subprocess_exec(
            *self.argv, *args, cwd=self.work, env=self.env, start_new_session=True,
            stdin=asyncio.subprocess.DEVNULL, stdout=stdout, stderr=stderr))

        async def cleanup():
            async with asyncio.timeout(4):
                await stop_child(await start)

        try:
            yield await asyncio.shield(start)
        finally:
            closing = asyncio.create_task(cleanup())
            try:
                await asyncio.shield(closing)
            finally:
                await closing

    async def connect(self, daemon):
        raw = await daemon.stdout.readline()
        if raw.strip() == b"{":
            raw += await daemon.stdout.readuntil(b"\n}\n")
        info = json.loads(raw)
        record = json.loads((self.home / "paseo.pid").read_text())
        require(info["action"] == "started" and info["home"] == str(self.home)
                and info["pid"] == record["pid"] == daemon.pid and daemon.returncode is None
                and os.path.samefile(f"/proc/{daemon.pid}/exe", self.argv[0])
                and info["listen"] == record["listen"], "wrong_daemon")
        endpoint = f'ws://{info["listen"]}/ws'
        host, port = local_endpoint(endpoint)  # 127.0.0.1 only, excludes :6767
        require(info["listen"] == f"{host}:{port}", "wrong_listener")
        token = (self.home / "local-credential").read_text().strip()
        return await PaseoSession.connect(endpoint, token)

    def peer_log(self):
        path = self.root / "peer-processes.jsonl"
        return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []

    @asynccontextmanager
    async def daemon(self, report):
        with tempfile.TemporaryFile(dir=self.root) as errors:
            try:
                async with self.child("daemon", "start", "--foreground", "--listen",
                                      "127.0.0.1:0", "--json", stderr=errors) as daemon:
                    async with asyncio.timeout(20):
                        session = await self.connect(daemon)
                    try:
                        yield daemon, session
                        require(daemon.returncode is None, "daemon_exited")
                    finally:
                        await asyncio.wait_for(session.close(), 2)
                        # Give the daemon's provider supervisor time to reap the
                        # peer before child() applies its last-resort group kill.
                        if daemon.returncode is None:
                            daemon.terminate()
                            await asyncio.wait_for(daemon.wait(), 10)
            finally:
                pids = {r["pid"] for r in self.peer_log() if r["kind"] == "spawn"}
                async with asyncio.timeout(3):
                    while any(Path(f"/proc/{pid}").exists() for pid in pids):
                        await asyncio.sleep(0.025)
                report["peers_reaped"] = len(pids)
            report["daemon_exit"] = daemon.returncode
            errors.seek(0)
            require(os.fstat(errors.fileno()).st_size <= 1024 * 1024, "excessive_daemon_stderr")
            require(b"panic" not in errors.read().lower(), "daemon_panic")
            require(daemon.returncode == 0, "unclean_daemon_exit")

    async def populate(self, session):
        reply = await session.request({"type": "agent.create.request", "agentId": self.agent,
                                       "config": {"provider": "pi", "cwd": str(self.work)}})
        require(reply["agent"]["id"] == self.agent, "agent_mismatch")
        reply = await session.request({"type": "send_agent_message_request", "agentId": self.agent,
                                       "messageId": "pipe-start", "text": PROMPT})
        require(reply.get("agentId") == self.agent and reply.get("accepted") is True,
                "prompt_not_accepted")
        state = self.root / "peer-state-0.json"
        while not state.exists():
            await asyncio.sleep(0.02)
        events = self.peer_log()
        prompts = [r["pid"] for r in events if r["kind"] == "prompt" and r["agent"] == 0]
        require(len(prompts) == 1 and prompts[0] in {r["pid"] for r in events if r["kind"] == "spawn"},
                "wrong_peer")
        require(json.loads(state.read_text())["phase"] == "waiting", "peer_not_waiting")
        atomic_epoch(self.root, time.monotonic() + 0.05)
        while stopped_seq(json.loads(state.read_text()), 0, prompts[0], COUNT) is None:
            await asyncio.sleep(0.02)
        while True:
            reply = await session.request({"type": "fetch_agent_request", "agentId": self.agent})
            agent = reply["agent"]
            require(agent["id"] == self.agent and agent["status"] in ("idle", "running"), "turn_failed")
            if agent["status"] == "idle":
                break
            await asyncio.sleep(0.025)
        rows = expected(self.marker)
        actual, _, _ = await ws_history(session, self.agent, 64, len(rows))
        compare("fixture/WS", rows, actual)
        return rows
