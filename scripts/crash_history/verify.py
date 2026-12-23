#!/usr/bin/env python3
"""RP-9O: crash only our foreground daemon, then reconcile its history in-place."""
import argparse
import asyncio
from contextlib import asynccontextmanager
import ctypes
import fcntl
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import uuid

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from benchlib.process import isolated_env, run_owned
from benchlib.websocket import WebSocketError, local_endpoint
from cli_history.oracle import CheckError, cli_rows, compare, require
from crash_history.oracle import INTERRUPT_AFTER, Subscriber, fixture, pages, snapshot


def reap_descendants():
    # Called only after joining daemon and CLI in this dedicated Linux subreaper.
    # Providers can own different process groups. Allow EOF shutdown first.
    start = time.monotonic()
    while time.monotonic() - start < 4:
        try:
            pid, _ = os.waitpid(-1, os.WNOHANG)
        except ChildProcessError:
            return
        if pid:
            continue
        elapsed = time.monotonic() - start
        if elapsed > 0.5:
            children = Path(f"/proc/self/task/{os.getpid()}/children").read_text().split()
            for child in map(int, children):
                if os.waitpid(child, os.WNOHANG)[0] == 0:
                    os.kill(child, signal.SIGTERM if elapsed < 1 else signal.SIGKILL)
        time.sleep(0.02)
    raise CheckError("descendant cleanup timeout")


def writer_busy(txn):
    try:
        fcntl.flock(txn, fcntl.LOCK_SH | fcntl.LOCK_NB)
    except BlockingIOError:
        return True
    fcntl.flock(txn, fcntl.LOCK_UN)
    return False


class Trial:
    def __init__(self, source, root, report):
        self.root = root
        self.report = report
        self.home = root / "paseo"
        self.work = root / "work"
        self.work.mkdir()
        binary = root / "rust-paseo"
        require(source.is_file() and os.access(source, os.X_OK), "expected an executable CLI")
        # The shared build may be replaced during the test. Never run it in place.
        shutil.copy(source, binary)
        with binary.open("rb") as stream:
            report["sha256"] = hashlib.file_digest(stream, "sha256").hexdigest()
        self.argv = [binary, "--home", self.home, "--json"]
        commands = root / "bin"
        commands.mkdir()
        peer = commands / "pi"
        shutil.copyfile(Path(__file__).with_name("peer.py"), peer)
        peer.chmod(0o700)
        report["peer_sha256"] = hashlib.sha256(peer.read_bytes()).hexdigest()
        (commands / "git").symlink_to("/usr/bin/git")
        self.env = isolated_env(root)
        self.env.update(PATH=str(commands), PI_COMMAND=str(peer), LANG="C.UTF-8")
        self.agent = str(uuid.uuid4())
        self.log = self.home / "timelines" / f"{self.agent}.jsonl"
        self.committed = []
        self.prefix = b""
        self.partial = b""
        self.turns = []

    async def connect(self):
        while self.child.poll() is None:
            try:
                record = json.loads((self.home / "paseo.pid").read_text())
            except (FileNotFoundError, json.JSONDecodeError):
                record = {}
            # Never connect to a previous generation's stale PID/listen record.
            if record.get("pid") == self.child.pid and record.get("listen"):
                endpoint = f"ws://{record['listen']}/ws"
                local_endpoint(endpoint)
                token = (self.home / "local-credential").read_text().strip()
                return await Subscriber.connect(endpoint, token)
            await asyncio.sleep(0.02)
        raise CheckError("daemon exited during startup")

    @asynccontextmanager
    async def daemon(self, phase, *, crash=False):
        self.report.update(phase=phase, case="startup")
        child = self.child = subprocess.Popen(
            [*self.argv, "daemon", "start", "--foreground", "--listen", "127.0.0.1:0"],
            cwd=self.work, env=self.env, start_new_session=True, stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            session = await asyncio.wait_for(self.connect(), 10)
            try:
                yield session
                if crash:
                    require(child.returncode == -signal.SIGKILL, "missing crash")
                else:
                    require(not session.failed and session.events.empty(), "unexpected stream tail")
            finally:
                await asyncio.wait_for(session.close(), 3)
            if not crash:
                self.report["case"] = "normal shutdown"
                require(child.poll() is None, "unexpected daemon exit")
                child.terminate()
                require(child.wait(timeout=10) == 0, "daemon shutdown failed")
        finally:
            try:
                if child.poll() is None:
                    child.kill()
                    child.wait(timeout=3)
            finally:
                reap_descendants()

    def check_prompts(self):
        actual = (self.root / "prompts").read_text().splitlines()
        require(actual == [f"{n:02}" for n in range(1, len(self.turns) + 1)],
                "peer prompt skipped, repeated or replayed")

    async def send(self, session, number, *, interrupt=False):
        self.report["case"] = f"live round {number}"
        async with asyncio.timeout(15):
            records = await session.send(number, len(self.committed), interrupt=interrupt)
            turn = records[0].turn
            require(turn not in self.turns, "reused turn id")
            self.turns.append(turn)
            self.committed.extend(records)
            state = await session.request({"type": "fetch_agent_request", "agentId": self.agent})
            require(state["agent"]["id"] == self.agent
                    and state["agent"]["status"] == ("running" if interrupt else "idle"),
                    "wrong turn state")
        self.check_prompts()
        self.prefix = snapshot(self.log.read_bytes(), self.committed, self.prefix).prefix
        self.partial = b""

    async def crash(self, session, pending=()):
        self.report["case"] = "SIGKILL writing" if pending else "SIGKILL settled"
        require(not session.failed and session.events.empty(), "unexpected event before crash")
        require(self.child.poll() is None, "daemon already exited")
        # Direct, unreaped Popen child only. Never target a group or a saved PID.
        self.child.kill()
        require(self.child.wait(timeout=3) == -signal.SIGKILL, "wrong crash exit")
        await asyncio.wait_for(session.reader_task, 3)
        require(session.failed == "session_read_failed" and session.events.qsize() == 1
                and session.events.get_nowait() is None, "unexpected event at crash")
        data = self.log.read_bytes()
        frozen = snapshot(data, self.committed, self.prefix, pending)
        extra = len(frozen.rows) - len(self.committed)
        require(not pending or extra < len(pending), "no write in flight")
        self.report["crashes"].append({
            "barrier": "writer_blocked" if pending else "completed", "exit": self.child.returncode,
            "committed": len(self.committed), "push_only": session.push_only,
            "sent_in_flight": len(pending), "extra_complete": extra,
            "partial_bytes": frozen.partial_bytes, "recover": len(frozen.rows)})
        # Even unacknowledged complete rows are mandatory on every later read.
        self.committed.extend(pending[:extra])
        self.prefix, self.partial = frozen.prefix, data[len(frozen.prefix):]

    async def interrupt_writer(self, session):
        self.report["case"] = "wait for in-flight writer"
        # TimelineWriter orders exclusive txn.lock -> exclusive JSONL. Hold only
        # the latter shared, then observe the former busy after releasing the peer.
        # Nonblocking probes avoid lock inversion. Keep the gate through waitpid.
        with self.log.open("rb") as history, self.log.with_suffix(".txn.lock").open("rb") as txn:
            fcntl.flock(history, fcntl.LOCK_SH | fcntl.LOCK_NB)
            require(not writer_busy(txn), "writer busy before gate")
            (self.root / "release").touch(exist_ok=False)
            async with asyncio.timeout(10):
                while not (self.root / "sent").exists() or not writer_busy(txn):
                    require(self.child.poll() is None and not session.failed, "lost writer at gate")
                    await asyncio.sleep(0.01)
            replies = fixture(6, self.turns[-1], 17)[1:]
            sent = json.loads((self.root / "sent").read_bytes())
            require(sent == [r.text for r in replies], "peer write receipt mismatch")
            await self.crash(session, replies[INTERRUPT_AFTER:])

    async def verify_history(self, session, phase):
        self.report["case"] = f"{phase} disk"
        self.check_prompts()
        data = self.log.read_bytes()
        require(data in (self.prefix, self.prefix + self.partial), "recovered file changed")
        rows = snapshot(self.prefix, self.committed).rows
        stats = self.report["checks"][phase] = {"rows": len(rows), "cli_reads": 0}
        for projection, width in (("canonical", 21), ("projected", 32)):
            self.report["case"] = f"{phase} {projection}"
            stats[projection] = await pages(session, self.agent, rows, projection, width)
        expected = [(r.kind, r.text) for r in self.committed]
        for tail in (None, 200, 43, 1):
            self.report["case"] = f"{phase} CLI logs tail={tail}"
            args = [] if tail is None else ["--tail", str(tail)]
            async with asyncio.timeout(10):
                output = await run_owned([*self.argv, "logs", self.agent, *args], self.work, self.env)
            actual = cli_rows(json.loads(output), self.agent)
            compare("CLI logs", expected if tail is None else expected[-tail:], actual)
            stats["cli_reads"] += 1
        self.check_prompts()

    async def run(self):
        async with self.daemon("complete", crash=True) as session:
            self.report["case"] = "create and subscribe"
            created = await session.request({"type": "agent.create.request", "agentId": self.agent,
                                             "config": {"provider": "pi", "cwd": str(self.work)}})
            require(created["agent"]["id"] == self.agent, "create identity mismatch")
            await session.subscribe(self.agent)
            for number in range(1, 6):  # 210 short rows: cross the CLI page boundary.
                await self.send(session, number)
            await self.crash(session)
        async with self.daemon("writing", crash=True) as session:
            await self.verify_history(session, "after_completed")
            await session.subscribe(self.agent)
            await self.send(session, 6, interrupt=True)
            await self.interrupt_writer(session)
        async with self.daemon("resume") as session:
            await self.verify_history(session, "after_writing")
            await session.subscribe(self.agent)
            await self.send(session, 7)
            await self.verify_history(session, "continued")
        async with self.daemon("reopen") as session:
            await self.verify_history(session, "reopened")
        self.check_prompts()
        require(self.log.read_bytes() == self.prefix, "history changed at shutdown")
        self.report.update(phase="cleanup", case="finished", descendants_after=0)


async def verify(source, report):
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, asyncio.current_task().cancel)
    # PR_SET_CHILD_SUBREAPER is confined to this standalone verifier.
    require(ctypes.CDLL(None).prctl(36, 1, 0, 0, 0) == 0, "subreaper unavailable")
    async with asyncio.timeout(120):
        with tempfile.TemporaryDirectory(prefix="crash-history-", dir="/tmp") as tmp:
            await Trial(source, Path(tmp), report).run()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    args = parser.parse_args()
    report = {"ok": False, "phase": "setup", "case": "pin CLI", "crashes": [], "checks": {}}
    try:
        asyncio.run(verify(args.binary, report))
        report["ok"] = True
    except (CheckError, WebSocketError) as error:
        report["error"] = str(error)[:200]
    except (Exception, asyncio.CancelledError, KeyboardInterrupt) as error:
        report["error"] = type(error).__name__
    print(json.dumps(report, sort_keys=True))
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
