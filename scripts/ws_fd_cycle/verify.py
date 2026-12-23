#!/usr/bin/env python3
"""RP-7W: serial connection churn against one isolated, pinned Rust daemon."""
import asyncio
from contextlib import asynccontextmanager
import json
import os
from pathlib import Path
import secrets
import signal
import struct
import sys
import tempfile
import time
import unittest

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from artifact_pin.pin import pinned_cli
from benchlib.process import isolated_env, spawn_owned, stop_child
from benchlib.real import PaseoSession
from benchlib.websocket import local_endpoint
from control import calibrate
from sampling import CheckError, INTERVAL, STABLE, recover, require, snapshot, timed, verdict
import test_sampling


SOURCE = Path("/home/ubuntu/ws/project/rust-paseo/target/shared-dev/debug/rust-paseo")
MODES = ("close", "mid_frame")
ROUNDS = MODES * 3
PER_ROUND = 8


@asynccontextmanager
async def owned(name, argv, root, env, exits, *, stdin=asyncio.subprocess.DEVNULL):
    # A cancellation during spawn must not lose the handle to a new process group.
    start = asyncio.create_task(spawn_owned(argv, root, env, stdin=stdin))

    async def cleanup():
        async with asyncio.timeout(4):
            child = await start
            if child.returncode is None:
                await stop_child(child)
            exits[name] = child.returncode

    try:
        yield await asyncio.shield(start)
    finally:
        closing = asyncio.create_task(cleanup())
        try:
            await asyncio.shield(closing)
        except asyncio.CancelledError:
            await closing
            raise
    require(exits[name] == 0, "unclean_exit")


async def ready(child, binary, home):
    # Match benchlib's startup allowance on busy hosts. This is outside the
    # measured FD recovery budget, which starts at each disconnect.
    async with asyncio.timeout(25):
        line = await child.stdout.readline()
        if line.strip() == b"{":
            line += await child.stdout.readuntil(b"\n}\n")
    info = json.loads(line)
    record = json.loads((home / "paseo.pid").read_text())
    require(info["action"] == "started" and info["home"] == str(home)
            and info["pid"] == record["pid"] == child.pid and child.returncode is None
            and os.path.samefile(f"/proc/{child.pid}/exe", binary)
            and info["listen"] == record["listen"], "wrong_daemon")
    endpoint = f'ws://{info["listen"]}/ws'
    host, port = local_endpoint(endpoint)
    require(info["listen"] == f"{host}:{port}", "wrong_listener")
    token = (home / "local-credential").read_text().strip()
    require(len(token) == 43, "invalid_credential")
    return endpoint, token


async def exchange(child, endpoint, token, mode, *, sample_live=False):
    async with asyncio.timeout(4):
        session = await PaseoSession.connect(endpoint, token)
        try:
            # benchlib checks requestId, response type and RPC errors. Disconnected
            # sessions can remain listed, but the current session must be live.
            payload = await session.request({"type": "daemon.clients.list.request",
                                             "includeInternal": True}, timeout=2)
            current = [r for r in payload["sessions"] if r.get("isCurrentSession") is True]
            require(len(current) == 1 and type(current[0]["socketCount"]) is int
                    and current[0]["socketCount"] == 1 and current[0]["sessionId"], "bad_rpc")
            live = snapshot(child) if sample_live else None
            ws = session.socket
            require(not ws.closed and not ws.writer.is_closing(), "premature_close")
            if mode == "close":
                start = time.monotonic()
                await ws._send(8, struct.pack("!H", 1000))
            else:
                # A masked text frame declares 16 bytes but only one arrives before FIN.
                mask = secrets.token_bytes(4)
                ws.writer.write(b"\x81\x90" + mask + bytes([ord("{") ^ mask[0]]))
                await ws.writer.drain()
                start = time.monotonic()
                ws.writer.write_eof()
            ws.closed = True  # Don't add a second Close, or one after the partial frame.
        finally:
            await session.close()
    return start, live


async def warmup(child, endpoint, token):
    initial = snapshot(child)
    require(initial["socket"] > 0, "no_listener")
    for mode in MODES:
        await exchange(child, endpoint, token, mode)
    # Allow lazy initialization, but never normalize a warmup connection into idle.
    stable = 0
    previous = None
    async with asyncio.timeout(2):
        while stable < STABLE:
            await asyncio.sleep(INTERVAL)
            counts = snapshot(child)
            stable = stable + 1 if counts == previous else 1
            if counts["socket"] != initial["socket"]:
                stable = 0
            previous = counts
    return counts


async def cycles(child, endpoint, token, report):
    report["phase"] = "warmup"
    base = await warmup(child, endpoint, token)
    report.update(baseline=base, phase="cycles", rounds=[])
    for mode in ROUNDS:
        before = snapshot(child)
        for i in range(PER_ROUND):
            start, live = await exchange(child, endpoint, token, mode, sample_live=i == PER_ROUND - 1)
        result = await recover(child, base, start, timed(child, start))
        report["rounds"].append({"mode": mode, "rpcs": PER_ROUND, "before": before,
                                 "live": live, **result})
    await asyncio.sleep(0.2)
    report["final"] = snapshot(child)
    report["verdict"] = verdict(base, report["rounds"], len(ROUNDS), report["final"])
    require(report["verdict"]["ok"], "descriptor_drift")
    require(child.returncode is None, "premature_exit")


async def run(report):
    loop = asyncio.get_running_loop()
    task = asyncio.current_task()

    def interrupt():
        if not task.cancelling():
            task.cancel()

    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, interrupt)
    async with asyncio.timeout(50):
        with tempfile.TemporaryDirectory(prefix="ws-fd-cycle-", dir="/tmp") as directory:
            root = Path(directory)
            env = isolated_env(root)
            env["PATH"] = str(root / "empty-bin")
            home = root / "paseo"
            (home / "config.json").write_text('{"daemon":{"relay":{"enabled":false}}}')
            report["phase"] = "control"
            command = [sys.executable, "-I", "-S", HERE / "control.py"]
            async with owned("control", command, root, env, report["exits"],
                             stdin=asyncio.subprocess.PIPE) as child:
                async with asyncio.timeout(8):
                    report["control"] = await calibrate(child)
            report["phase"] = "pin"
            with pinned_cli(SOURCE, parent=root) as cli:
                report.update(phase="startup", binary_sha256=cli.sha256)
                command = [cli.path, "--home", home, "daemon", "start", "--foreground",
                           "--listen", "127.0.0.1:0", "--json"]
                async with owned("daemon", command, root, env, report["exits"]) as child:
                    endpoint, token = await ready(child, cli.path, home)
                    await cycles(child, endpoint, token, report)
                    report["phase"] = "cleanup"
    require(report["exits"] == {"control": 0, "daemon": 0}, "incomplete_cleanup")


def main():
    report = {"ok": False, "phase": "self_test", "exits": {}}
    try:
        tests = unittest.defaultTestLoader.loadTestsFromModule(test_sampling)
        result = tests.run(unittest.TestResult())
        require(result.testsRun and result.wasSuccessful() and not result.skipped, "self_test_failed")
        report["tests"] = result.testsRun
        asyncio.run(run(report))
        report.update(ok=True, phase="complete")
    except CheckError as error:
        report["error"] = str(error)
    except (Exception, KeyboardInterrupt, asyncio.CancelledError) as error:
        report["error"] = type(error).__name__  # Never emit paths, wire data or child logs.
    print(json.dumps(report, sort_keys=True))
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
