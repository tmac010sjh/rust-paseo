#!/usr/bin/env python3
"""RP-8N: lose a serving candidate, revert a read, then promote its restart."""
import argparse
import asyncio
from collections import Counter
from contextlib import AsyncExitStack, asynccontextmanager
import errno
import json
import os
from pathlib import Path
import secrets
import signal
import sys
import tempfile

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from artifact_pin.pin import pinned_cli
from benchlib.process import isolated_env, spawn_owned, stop_child
from benchlib.websocket import WebSocketError, local_endpoint
from upgrade_drain.loopback import Daemon, DrillError, Router, launch, require
from upgrade_drain.probes import connect, probe, reason
from upgrade_revert.observations import DISCONNECTS, Observations


@asynccontextmanager
async def restart(binary, root, first, exits):
    # upgrade_drain.launch exclusively creates its root. Reopen the original
    # candidate home here, without rewriting credentials, config or server-id.
    home = root / "paseo"
    require(first.process.returncode == 0 and (home / "server-id").read_text().strip()
            == first.server_id, "candidate_home_changed")
    env = isolated_env(root)
    env["PATH"] = str(root / "empty-bin")
    child = await spawn_owned([binary, "--home", home, "daemon", "start", "--foreground",
                               "--listen", "127.0.0.1:0", "--json"], root, env)
    try:
        async with asyncio.timeout(8):
            line = await child.stdout.readline()
            if line.strip() == b"{":
                line += await child.stdout.readuntil(b"\n}\n")
        ready = json.loads(line)
        record = json.loads((home / "paseo.pid").read_text())
        require(ready.get("action") == "started" and ready.get("home") == str(home)
                and ready.get("pid") == record["pid"] == child.pid != first.process.pid
                and os.path.samefile(f"/proc/{child.pid}/exe", binary)
                and ready.get("listen") == record["listen"]
                and record["serverId"] == first.server_id, "restart_identity")
        endpoint = f'ws://{record["listen"]}/ws'
        local_endpoint(endpoint)
        yield Daemon("restarted", child, endpoint, first.server_id)
    finally:
        if child.returncode is None:
            async with asyncio.timeout(3):
                await stop_child(child)
        exits["restarted"] = child.returncode


class RevertRouter(Router):
    """Only the injected shutdown can race the tunnel's final write_eof."""
    stopping = None
    expected_close_errors = 0

    async def forward(self, reader, writer, target):
        try:
            await super().forward(reader, writer, target)
        except* OSError as errors:
            # On Linux shutdown(SHUT_WR) after the daemon has closed both
            # directions may raise ENOTCONN. Do not forgive other I/O errors.
            codes = [getattr(e, "errno", None) for e in errors.exceptions]
            if target is not self.stopping or codes != [errno.ENOTCONN]:
                raise
            self.expected_close_errors += 1


class Drill:
    def __init__(self, router, old, token, log, report):
        self.router = router
        self.old = old
        self.token = token
        self.log = log
        self.report = report
        self.router.accepted["restarted"] = 0

    async def hold(self, stack, target, stream):
        with self.log.read(self.report["phase"], stream, target.name, "open"):
            async with asyncio.timeout(3):
                client = await stack.enter_async_context(
                    connect(self.router.endpoint, self.token, target))
                await client.read()
        return client

    async def check_old(self):
        with self.log.read(self.report["phase"], "held_old", "old", "held"):
            # Connection.read also checks the original session ID on every reply.
            await self.held.read()

    async def fresh(self, target, *, retry_of=None):
        with self.log.read(self.report["phase"], "entry", target.name, "fresh", retry_of=retry_of):
            async with asyncio.timeout(3):
                others = await probe(self.router.endpoint, self.token, target)
                if target is self.old:
                    require(others >= 1, "missing_held_old_socket")

    async def promote(self, target, phase):
        require(self.router.target is self.old and target.endpoint != self.old.endpoint
                and target.server_id != self.old.server_id, "invalid_promotion")
        self.report["phase"] = phase + "_gate"
        with self.log.read(self.report["phase"], "readiness", target.name, "direct"):
            async with asyncio.timeout(3):
                await probe(target.endpoint, self.token, target)
                require(target.version == self.old.version, "version_changed")
        self.report["versions"][target.name] = target.version
        await self.fresh(self.old)
        await self.check_old()
        self.router.target = target
        self.report["phase"] = phase

    async def revert(self, candidate, client):
        await self.router.wait_count(candidate, 1)
        require(self.router.target is candidate and client.session.failed is None
                and self.log.requests[-1]["served_by"] == candidate.name, "lost_before_stop")
        self.report["phase"] = "candidate_exit"
        last_success = self.log.requests[-1]["end_ms"]
        self.router.stopping = candidate
        self.report["stop_requested_ms"] = self.log.elapsed_ms()
        await candidate.retire()
        self.report["exit_observed_ms"] = self.log.elapsed_ms()
        self.report["disconnect_known_before_read"] = client.session.failed is not None
        # Exercise the existing connection, never dial a released port. A session
        # that already observed EOF rejects this read locally before sending.
        try:
            with self.log.read("candidate_exit", "entry", candidate.name, "held") as request:
                await client.read()
        except WebSocketError as error:
            require(str(error) in DISCONNECTS
                    and client.session.failed == str(error), "not_a_disconnect")
            self.report["disconnect_reason"] = str(error)
        else:
            raise DrillError("stopped_candidate_replied")
        await self.router.wait_count(candidate, 0)
        self.router.stopping = None
        self.report["expected_disconnects"] = 1
        self.router.target = self.old
        self.report["phase"] = "fallback"
        await self.fresh(self.old, retry_of=request)
        recovered = self.log.requests[-1]["end_ms"]
        self.report["stop_to_fallback_ms"] = round(recovered - self.report["stop_requested_ms"], 3)
        self.report["candidate_reply_to_fallback_ms"] = round(recovered - last_success, 3)
        await self.check_old()
        await self.fresh(self.old)

    async def roll(self, binary, candidate_root, exits):
        self.report["phase"] = "baseline"
        async with AsyncExitStack() as old_stack:
            self.held = await self.hold(old_stack, self.old, "held_old")
            self.report["versions"]["old"] = self.old.version
            await self.fresh(self.old)
            async with (launch(binary, candidate_root, self.token, exits) as first,
                        AsyncExitStack() as candidate_stack):
                await self.promote(first, "cutover")
                client = await self.hold(candidate_stack, first, "entry")
                await self.check_old()
                with self.log.read("cutover", "entry", first.name, "held"):
                    await client.read()
                await self.revert(first, client)

            self.report["phase"] = "restart"
            async with restart(binary, candidate_root, first, exits) as second:
                await self.promote(second, "recutover")
                await self.fresh(second)
                await self.check_old()
                await self.fresh(second)
                await self.router.wait_count(second, 0)
                self.report["phase"] = "cleanup"
                await second.retire()
        await self.router.wait_count(self.old, 0)
        require(not self.router.tunnels and not self.router.errors, "forwarding_failure")


async def exercise(binary, root, report):
    token = secrets.token_urlsafe(32)
    cleanup = report["cleanup"]
    exits = cleanup["daemon_exits"]
    async with launch(binary, root / "old", token, exits) as old:
        router = RevertRouter(old)
        log = Observations()
        try:
            async with router:
                drill = Drill(router, old, token, log, report)
                await drill.roll(binary, root / "candidate", exits)
        finally:
            report.update(log.report(), admissions=router.accepted)
            cleanup.update(tunnels_left=len(router.tunnels), forward_errors=router.errors,
                           expected_close_errors=router.expected_close_errors,
                           listener_closed=not getattr(router, "listener", None)
                           or not router.listener.is_serving())
        require(cleanup["listener_closed"] and not router.tunnels and not router.errors,
                "router_cleanup_failed")
        observed = Counter(row["served_by"] for row in log.requests if row["via"] in ("fresh", "open"))
        require(observed == router.accepted, "admission_mismatch")
        await old.retire()
    require(exits == {"old": 0, "candidate": 0, "restarted": 0}, "daemon_cleanup_failed")
    require(report["failed_attempts"] == report["expected_disconnects"] == 1
            and report["failed_reads"] == 0, "unexpected_read_outcome")


async def run(binary, report):
    task = asyncio.current_task()

    def interrupt():
        if not task.cancelling():
            task.cancel()

    for sig in (signal.SIGINT, signal.SIGTERM):
        asyncio.get_running_loop().add_signal_handler(sig, interrupt)
    async with asyncio.timeout(30):
        temporary = tempfile.TemporaryDirectory(prefix="upgrade-revert-")
        root = Path(temporary.name).absolute()
        try:
            with temporary, pinned_cli(binary, parent=root) as cli:
                report["artifact"] = {"sha256": cli.sha256, "bytes": cli.size}
                report["phase"] = "startup"
                await exercise(cli.path, root, report)
        finally:
            report["cleanup"]["temp_removed"] = not root.exists()
        require(report["cleanup"]["temp_removed"], "temporary_files_left")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path, help="trusted local rust-paseo executable")
    args = parser.parse_args()
    report = {"ok": False, "phase": "pin", "scope": "same_binary", "versions": {},
              "cross_version_tested": False, "expected_disconnects": 0,
              "cleanup": {"daemon_exits": {}}}
    try:
        asyncio.run(run(args.binary, report))
    except (Exception, asyncio.CancelledError, KeyboardInterrupt) as error:
        report["error"] = reason(error)
    else:
        report.update(ok=True, phase="complete")
    print(json.dumps(report, sort_keys=True))
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
