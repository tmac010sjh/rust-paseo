#!/usr/bin/env python3
"""RP-9Q: interleave real CLI follow, projected history and independent WS events."""
import argparse
import asyncio
from contextlib import asynccontextmanager
import hashlib
import json
from pathlib import Path
import shutil
import signal
import sys
import tempfile
import uuid

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from benchlib.process import isolated_env, run_owned, spawn_owned, stop_child
from benchlib.real import PaseoSession
from benchlib.websocket import WebSocketError, local_endpoint
from cli_follow.gate import bridge, listener
from cli_follow.oracle import CheckError, Observer, require, subscription


UPSTREAM = Path("/home/ubuntu/ws/project/rust-paseo/target/upstream-ref/latest/node_modules/@getpaseo/cli")
REPEATED = "同文，不同轮"
CASES = (("logs", "--follow", 3, signal.SIGTERM), ("agent logs", "-f", 0, signal.SIGINT))


def upstream():
    """Read only the pinned v0.21 distribution. Never launch Node or its daemon."""
    version = json.loads((UPSTREAM / "package.json").read_text())["version"]
    require(version == "0.21.0", "expected upstream CLI v0.21.0")
    chunks = UPSTREAM / "dist/chunks"
    checks = {
        "chunk-L34NC2UD.js": ('name:"logs"', 'import("./logs-2CKZCPTS.js")'),
        "agent-JC3BKZUV.js": ('.command("logs")', 'from"./chunk-PBHU7INC.js"'),
        "logs-2CKZCPTS.js": ("as runFollowMode", "as createFollowJsonWriter", "chunk-PBHU7INC.js"),
        "chunk-PBHU7INC.js": ('"-f, --follow"', '.follow)', '.subscribeAgentTimeline(',
                              'JSON.stringify(', '"turn_completed"', 'Following logs'),
        "chunk-QL3FMSZF.js": ('.fetchAgentTimeline(', 'process.on("SIGINT"',
                              'process.on("SIGTERM"'),
    }
    for file, markers in checks.items():
        source = (chunks / file).read_text()
        require(all(marker in source for marker in markers), f"unsupported follow contract: {file}")
    return version


class Harness:
    def __init__(self, root, binary, report):
        self.root, self.report = root, report
        self.home = root / "paseo"
        self.work = root / "work"
        self.work.mkdir()
        # Pin both daemon and CLI even if a concurrent build replaces the source.
        self.exe = root / "rust-paseo"
        shutil.copy(binary, self.exe)
        with self.exe.open("rb") as stream:
            report["sha256"] = hashlib.file_digest(stream, "sha256").hexdigest()
        commands = root / "bin"
        commands.mkdir()
        peer = commands / "pi"
        shutil.copyfile(Path(__file__).with_name("peer.py"), peer)
        peer.chmod(0o700)
        (commands / "git").symlink_to("/usr/bin/git")
        self.env = isolated_env(root)
        self.env.update(PATH=str(commands), PI_COMMAND=str(peer), LANG="C.UTF-8")

    async def check_help(self):
        for command, *_ in CASES:
            self.report["stage"] = f"{command} --help"
            argv = [self.exe, "--home", self.home, *command.split(), "--help"]
            try:
                output = (await run_owned(argv, self.work, self.env)).decode()
            except RuntimeError:
                raise CheckError(f"unsupported or failed: {command} --help") from None
            require(all(s in output for s in (f" {command} ", "-f, --follow", "--tail", "--json")),
                    f"unsupported: {command} --follow --tail --json")

    async def ready(self, daemon):
        while daemon.returncode is None:
            try:
                record = json.loads((self.home / "paseo.pid").read_text())
                if record.get("pid") == daemon.pid and record.get("listen"):
                    self.endpoint = f"ws://{record['listen']}/ws"
                    local_endpoint(self.endpoint)  # accept only 127.0.0.1, never port 6767
                    self.token = (self.home / "local-credential").read_text().strip()
                    return
            except (FileNotFoundError, json.JSONDecodeError):
                pass
            await asyncio.sleep(0.02)
        raise CheckError("daemon exited before ready")

    @asynccontextmanager
    async def daemon(self):
        child = await asyncio.create_subprocess_exec(
            self.exe, "--home", self.home, "daemon", "start", "--foreground", "--listen", "127.0.0.1:0",
            cwd=self.work, env=self.env, start_new_session=True, stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL)
        try:
            await asyncio.wait_for(self.ready(child), 10)
            yield
            require(child.returncode is None, "unexpected daemon exit")
        finally:
            (self.root / "resume").touch()
            try:
                if child.returncode is None:
                    child.terminate()
                    await asyncio.wait_for(child.wait(), 8)
            finally:
                await asyncio.wait_for(stop_child(child), 3)
        require(child.returncode == 0, "unclean daemon shutdown")

    @asynccontextmanager
    async def session(self, cls=PaseoSession):
        client = await cls.connect(self.endpoint, self.token)
        try:
            yield client
        finally:
            await asyncio.wait_for(client.close(), 2)

    async def status(self, client):
        state = await client.request({"type": "fetch_agent_request", "agentId": self.agent})
        require(state["agent"]["id"] == self.agent, "wrong agent")
        return state["agent"]["status"]

    async def finish(self, text):
        await self.ref.message("assistant_message", text)
        # Publication of turn_completed can precede the idle snapshot.
        async with asyncio.timeout(5):
            while (state := await self.status(self.driver)) != "idle":
                require(state == "running", "turn did not settle normally")
                await asyncio.sleep(0.02)

    async def send(self, text):
        key = f"prompt-{len(self.ref.turns) + 1}"
        async with asyncio.timeout(12):
            reply = await self.driver.request({"type": "send_agent_message_request",
                                               "agentId": self.agent, "messageId": key,
                                               "text": text}, timeout=10)
            require(reply.get("agentId") == self.agent and reply.get("accepted") is True,
                    "prompt rejected")
            await self.ref.message("user_message", text, key)
            if text == "pause":
                while not (self.root / "paused").exists():
                    await asyncio.sleep(0.01)
                require(await self.status(self.driver) == "running", "missing active turn")
            else:
                await self.finish(text)

    async def readback(self, status):
        # New connection after CLI exit, plus a barrier on the original observer.
        async with self.session() as fresh:
            require(await self.status(fresh) == status, "unexpected post-exit agent state")
            page = await fresh.request({"type": "fetch_agent_timeline_request", "agentId": self.agent,
                                        "projection": "projected", "direction": "tail", "limit": 64})
            self.ref.check_page(page, len(self.ref.rows))
        require(await self.status(self.ref) == status and self.ref.events.empty(),
                "observer state or event count changed")
        return {"status": status, "readback": len(self.ref.rows)}

    async def follow(self, sock, private, command, flag, tail, stop):
        label = f"{command} {flag} --tail {tail} --json"
        stats = {"command": label, "stop": stop.name}
        self.report["cases"].append(stats)
        self.report["stage"] = "open follower"
        argv = [self.exe, "--home", private, *command.split(), self.agent, flag,
                "--tail", str(tail), "--json"]
        cli = await spawn_owned(argv, self.work, dict(self.env, PASEO_HOME=str(private)),
                                stderr=asyncio.subprocess.PIPE)
        rows = self.ref.rows
        interrupt = stop == signal.SIGINT
        try:
            async with asyncio.timeout(30), bridge(sock, self.endpoint) as gate:
                # The server is subscribed, but the CLI cannot yet request history.
                self.report["stage"] = "hold subscription ACK"
                async with gate.hold("agent.timeline.set_subscription.response") as (ack, early):
                    sub = subscription(ack, self.agent)
                    require(not early, "unexpected timeline before subscription")
                    await self.send(REPEATED)
                cut = len(rows)
                # These next two rows are live-only: the page already exists on the wire.
                self.report["stage"] = "hold history response"
                async with gate.hold("fetch_agent_timeline_response") as (page, buffered):
                    stats["overlap_seq"] = self.ref.check_overlap(page, buffered, sub, tail)
                    await self.send(REPEATED)
                gate.resume()
                self.report["stage"] = "match history and queued live output"
                require(b"Following logs" in await cli.stderr.readline(), "missing follow banner")
                received = await self.ref.read_cli(cli, cut - tail)
                # No snapshot can contain this turn. Require delivery before stopping.
                self.report["stage"] = "append after follow banner"
                live = len(rows)
                await self.send("pause" if interrupt else "last live reply")
                received.extend(await self.ref.read_cli(cli, live))
                stats.update(received_seq=received, matched=len(received),
                             history=tail, live=len(received) - tail)
                self.report["stage"] = "stop follower and drain"
                cli.send_signal(stop)
                stdout, stderr = await asyncio.wait_for(cli.communicate(), 5)
                stats["exit_code"] = cli.returncode
                require(cli.returncode == 0 and not stdout and not stderr,
                        "unclean exit or trailing follower output")
        finally:
            await asyncio.wait_for(stop_child(cli), 3)
        self.report["stage"] = "post-exit daemon readback"
        stats["after_exit"] = await self.readback("running" if interrupt else "idle")
        if interrupt:
            (self.root / "resume").touch()
            await asyncio.wait_for(self.finish("pause"), 6)
            stats["after_resume"] = await self.readback("idle")

    async def exercise(self):
        self.report["stage"] = "daemon start"
        async with self.daemon(), self.session() as self.driver, self.session(Observer) as self.ref:
            self.report["stage"] = "offline agent and history seed"
            self.agent = str(uuid.uuid4())
            created = await self.driver.request({"type": "agent.create.request", "agentId": self.agent,
                                                 "config": {"provider": "pi", "cwd": str(self.work)}})
            require(created["agent"]["id"] == self.agent, "create identity mismatch")
            await self.ref.subscribe(self.agent)
            await self.send("history seed")
            with listener(self.home) as (sock, private):
                for case in CASES:
                    await self.follow(sock, private, *case)
            self.report.update(stage="cleanup", turns=len(self.ref.turns), ws_rows=len(self.ref.rows))


async def verify(binary, report):
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, asyncio.current_task().cancel)
    async with asyncio.timeout(75):
        report["upstream"] = upstream()
        report["auto_exit_on_turn"] = "unsupported; follow waits for SIGTERM or SIGINT"
        report["stage"] = "pin binary"
        with tempfile.TemporaryDirectory(prefix="cli-follow-", dir="/tmp") as tmp:
            harness = Harness(Path(tmp), binary, report)
            await asyncio.wait_for(harness.check_help(), 8)
            await harness.exercise()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    args = parser.parse_args()
    report = {"ok": False, "stage": "v0.21 follow reference", "cases": []}
    try:
        asyncio.run(verify(args.binary, report))
    except (KeyboardInterrupt, asyncio.CancelledError):
        report["error"] = "interrupted"
    except Exception as error:
        report["error"] = (str(error) if isinstance(error, (CheckError, WebSocketError))
                           else type(error).__name__)
    else:
        report["ok"] = True
        del report["stage"]
    print(json.dumps(report))
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
