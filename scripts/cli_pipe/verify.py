#!/usr/bin/env python3
"""RP-8V: real logs pipes, downstream close and recovery on one local daemon."""
import argparse
import asyncio
import json
from pathlib import Path
import signal
import sys
import tempfile
import time

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from artifact_pin.pin import pinned_cli
from benchlib.websocket import WebSocketError
from cli_history.oracle import CheckError, cli_rows, compare, require
from cli_pipe.fixture import Fixture
from cli_pipe.pipe_cases import FORMATS, MODES, exercise, wire
from stream_fences.evidence import Mismatch
from upgrade_drain.loopback import DrillError
from upgrade_drain.probes import Connection
from ws_fd_cycle import sampling


async def tail(fixture, rows):
    async with asyncio.timeout(6):
        async with fixture.child("logs", fixture.agent, "--json", "--tail", "1") as child:
            stdout, stderr = await child.communicate()
            require(not stderr and child.returncode == 0, "followup_failed")
            compare("followup", rows[-1:], cli_rows(json.loads(stdout), fixture.agent))


async def matrix(fixture, daemon, session, rows, report):
    # Count sockets, not retained resume/session rows. Connection pins the
    # control session ID and excludes its own socket throughout this run.
    control = Connection(session)

    async def sample():
        clients = await control.read()
        return {"client_sockets": clients, **sampling.snapshot(daemon)}

    async def settled(baseline=None):
        stable = 0
        previous = None
        async with asyncio.timeout(3):
            while True:
                current = await sample()
                if current["client_sockets"] or (baseline is not None and current != baseline):
                    stable = 0
                else:
                    stable = stable + 1 if previous == current else 1
                if stable >= sampling.STABLE:
                    return current
                previous = current
                await asyncio.sleep(sampling.INTERVAL)

    report["phase"] = "baseline"
    await tail(fixture, rows)
    baseline = report["baseline"] = await settled()
    for fmt in FORMATS:
        image = wire(fmt, fixture.agent, rows)
        cases = report["formats"][fmt] = {}
        for mode in MODES:
            report["phase"] = f"{fmt}/{mode}"
            stats = cases[mode] = {}
            async with asyncio.timeout(12):
                await exercise(fixture, fmt, mode, image, stats, sample)
            if mode == "pause":
                live = stats["live"]
                require(live["client_sockets"] == 1 and live["socket"] > baseline["socket"],
                        "missing_live_client")
            report["phase"] = f"{fmt}/{mode}/followup"
            await tail(fixture, rows)
            stats["tail_verified"] = True
            report["phase"] = f"{fmt}/{mode}/recovery"
            start = time.monotonic()
            idle = await settled(baseline)
            stats.update(idle_fds=idle["total"], idle_clients=idle["client_sockets"],
                         stable_ms=round((time.monotonic() - start) * 1000, 1))


async def run(source, report):
    task = asyncio.current_task()

    def interrupt():
        if not task.cancelling():
            task.cancel()

    for sig in (signal.SIGINT, signal.SIGTERM):
        asyncio.get_running_loop().add_signal_handler(sig, interrupt)
    async with asyncio.timeout(90):
        with tempfile.TemporaryDirectory(prefix="cli-pipe-", dir="/tmp") as tmp:
            root = Path(tmp)
            with pinned_cli(source, parent=root) as cli:
                report.update(phase="startup", sha256=cli.sha256)
                fixture = Fixture(cli.path, root)
                async with fixture.daemon(report) as (daemon, session):
                    report["phase"] = "offline_history"
                    async with asyncio.timeout(20):
                        rows = await fixture.populate(session)
                    report["items"] = len(rows)
                    await matrix(fixture, daemon, session, rows, report)
                    report["phase"] = "shutdown"
    require(not root.exists() and report["peers_reaped"] > 0, "incomplete_cleanup")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    args = parser.parse_args()
    report = {"ok": False, "phase": "pin", "formats": {}}
    try:
        asyncio.run(run(args.binary, report))
    except (KeyboardInterrupt, asyncio.CancelledError):
        report["error"] = "interrupted"
    except (CheckError, sampling.CheckError, DrillError, Mismatch, WebSocketError) as exc:
        report["error"] = str(exc)
    except Exception as exc:
        # No paths, credential-bearing data, history, or raw child diagnostics.
        report["error"] = type(exc).__name__
    else:
        report.update(ok=True, phase="complete")
    print(json.dumps(report, separators=(",", ":")))
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
