#!/usr/bin/env python3
"""RP-7N: compare real CLI logs and paged WS history across a daemon restart."""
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

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from benchlib.process import isolated_env, run_owned, stop_child
from benchlib.real import PaseoSession
from benchlib.websocket import WebSocketError, local_endpoint
from cli_history.oracle import (CLI_PAGE, CheckError, TURNS, WIDTHS, cli_rows, compare,
                                duplicate_boundary, fixture, require, ws_history)


class Harness:
    def __init__(self, source, root, report):
        self.report = report
        self.home = root / "paseo"
        self.work = root / "work"
        self.work.mkdir()
        # Copy once: a concurrent queued build can replace the shared target.
        binary = root / "rust-paseo"
        require(source.is_file(), "expected a CLI executable file")
        shutil.copy(source, binary)
        with binary.open("rb") as stream:
            report["sha256"] = hashlib.file_digest(stream, "sha256").hexdigest()
        self.argv = [binary, "--home", self.home, "--json"]
        commands = root / "bin"
        commands.mkdir()
        peer = commands / "pi"
        shutil.copyfile(Path(__file__).with_name("peer.py"), peer)
        peer.chmod(0o700)
        (commands / "git").symlink_to("/usr/bin/git")
        self.env = isolated_env(root)
        self.env.update(PATH=str(commands), PI_COMMAND=str(peer), LANG="C.UTF-8")

    async def connect(self, daemon):
        while daemon.returncode is None:
            try:
                record = json.loads((self.home / "paseo.pid").read_text())
            except (FileNotFoundError, json.JSONDecodeError):
                record = {}
            if record.get("pid") == daemon.pid and record.get("listen"):
                endpoint = f"ws://{record['listen']}/ws"
                local_endpoint(endpoint)  # loopback only, never :6767
                token = (self.home / "local-credential").read_text().strip()
                return await PaseoSession.connect(endpoint, token)
            await asyncio.sleep(0.02)
        raise CheckError("daemon exited before ready")

    @asynccontextmanager
    async def daemon(self):
        child = await asyncio.create_subprocess_exec(
            *self.argv, "daemon", "start", "--foreground", "--listen", "127.0.0.1:0",
            cwd=self.work, env=self.env, start_new_session=True, stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL)
        try:
            async with asyncio.timeout(10):
                session = await self.connect(child)
            try:
                yield session
            finally:
                await asyncio.wait_for(session.close(), 2)
            require(child.returncode is None, "unexpected daemon exit")
        finally:
            try:
                if child.returncode is None:
                    child.terminate()
                    await asyncio.wait_for(child.wait(), 10)
            finally:
                await asyncio.wait_for(stop_child(child), 3)
        require(child.returncode == 0, "daemon shutdown failed")

    async def create(self, session):
        agent = str(uuid.uuid4())
        created = await session.request({"type": "agent.create.request", "agentId": agent,
                                         "config": {"provider": "pi", "cwd": str(self.work)}})
        require(created["agent"]["id"] == agent, "create identity mismatch")
        return agent

    async def populate(self, session, agent):
        for turn in range(1, TURNS + 1):
            self.report["case"] = f"send turn {turn}"
            reply = await session.request({"type": "send_agent_message_request", "agentId": agent,
                                           "messageId": f"history-{turn}", "text": f"turn {turn:02}"})
            require(reply.get("agentId") == agent and reply.get("accepted") is True,
                    "prompt not accepted")
            self.report["case"] = f"settle turn {turn}"
            async with asyncio.timeout(10):
                while True:
                    state = await session.request({"type": "fetch_agent_request", "agentId": agent})
                    info = state["agent"]
                    require(info["id"] == agent, "turn agent mismatch")
                    if info["status"] == "idle":
                        break
                    require(info["status"] == "running", "turn did not finish normally")
                    await asyncio.sleep(0.025)

    async def logs(self, agent, tail):
        args = [] if tail is None else ["--tail", str(tail)]
        async with asyncio.timeout(10):
            output = await run_owned([*self.argv, "logs", agent, *args], self.work, self.env)
        return cli_rows(json.loads(output), agent)

    async def snapshot(self, session, name, agent, expected, previous):
        stats = {"pages": {}, "logs": 0}
        self.report[self.report["phase"]][name] = stats
        samples = {}
        for width in WIDTHS:
            self.report["case"] = f"{name} ws width={width}"
            rows, anchors, pages = await ws_history(session, agent, width, len(expected))
            stats["pages"][width] = pages
            if not samples:
                if previous is not None:
                    compare("WS before/after", previous["rows"], rows)
                    compare("WS anchors before/after", previous["anchors"], anchors)
                compare("fixture/WS", expected, rows)
                samples.update(rows=rows, anchors=anchors)
                stats["items"] = len(rows)
            else:
                compare("WS page widths", samples["rows"], rows)
                compare("WS anchors across widths", samples["anchors"], anchors)
            if width == CLI_PAGE and expected:
                stats["duplicate_boundary"] = duplicate_boundary(rows, anchors)

        full = samples["rows"]
        for tail in [None, *self.report["tails"]]:
            case = "logs" if tail is None else f"logs --tail {tail}"
            self.report["case"] = f"{name} {case}"
            actual = await self.logs(agent, tail)
            if previous is not None:
                compare("CLI before/after", previous[case], actual)
            # In particular, [-0:] would accidentally select the entire history.
            suffix = full if tail is None else full[max(0, len(full) - tail):]
            compare("WS/CLI", suffix, actual)
            samples[case] = actual
            stats["logs"] += 1
        return samples


async def verify(source, report):
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, asyncio.current_task().cancel)
    expected = fixture()
    boundaries = (*WIDTHS, len(expected))
    report["tails"] = [0, 1, *(n + delta for n in boundaries for delta in (-1, 0, 1))]
    report["turns"] = TURNS
    async with asyncio.timeout(120):
        with tempfile.TemporaryDirectory(prefix="cli-history-", dir="/tmp") as tmp:
            harness = Harness(source, Path(tmp), report)
            baseline = {}
            for phase in ("before", "after"):
                report.update(phase=phase, case="daemon start")
                report[phase] = {}
                async with harness.daemon() as session:
                    if phase == "before":
                        report["case"] = "create agents"
                        agents = {"history": await harness.create(session),
                                  "empty": await harness.create(session)}
                        await harness.populate(session, agents["history"])
                    for name, agent in agents.items():
                        snapshot = await harness.snapshot(session, name, agent,
                                                          expected if name == "history" else [],
                                                          baseline.get(name))
                        if phase == "before":
                            baseline[name] = snapshot
                    report["case"] = "daemon shutdown"
            report["case"] = "cleanup"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    args = parser.parse_args()
    report = {"ok": False, "phase": "setup", "case": "pin binary"}
    try:
        asyncio.run(verify(args.binary, report))
    except (KeyboardInterrupt, asyncio.CancelledError):
        report["error"] = "interrupted"
    except Exception as error:
        # Never echo subprocess output, arbitrary JSON, paths or credentials.
        report["error"] = (str(error) if isinstance(error, (CheckError, WebSocketError))
                           else type(error).__name__)
    else:
        report["ok"] = True
        del report["phase"], report["case"]
    print(json.dumps(report))
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
