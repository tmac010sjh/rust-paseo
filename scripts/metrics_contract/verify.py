#!/usr/bin/env python3
"""Run offline mutations and two owned daemon lifetimes. Print only a safe summary."""

import asyncio
from contextlib import contextmanager
from http.client import HTTPConnection
import json
import os
from pathlib import Path
import re
import select
import shlex
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import time
import unittest

from contract import (ContractError, check_load, check_reset, check_window,
                      parse_diagnostics, parse_prometheus, require)

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
CACHE = HERE / ".cache"
sys.path.insert(0, str(HERE.parent))
from benchlib.real import PaseoSession
from benchlib.websocket import local_endpoint


def current(binary):
    """A sibling can overwrite the shared binary without updating the top-level .d."""
    try:
        if not binary.is_file() or not os.access(binary, os.X_OK):
            return False
        stamp = binary.stat().st_mtime_ns
        dep = binary.with_suffix(".d")
        if dep.stat().st_mtime_ns < stamp:
            return False
        sources = {Path(p) for p in shlex.split(dep.read_text())[1:]}
        required = {ROOT / "crates/paseo-cli/src/main.rs",
                    ROOT / "crates/paseo-daemon/src/lifecycle/metrics.rs"}
        manifests = [ROOT / "Cargo.toml", ROOT / "Cargo.lock", *(ROOT / "crates").glob("*/Cargo.toml"),
                     *(ROOT / "vendor").glob("*/Cargo.toml")]
        return required <= sources and all(p.is_relative_to(ROOT) and p.stat().st_mtime_ns <= stamp
                                           for p in [*sources, *manifests])
    except (OSError, ValueError):
        return False


def debug_cli():
    # Only the queue wrapper and shared build cache live outside this worktree.
    require(not CACHE.is_symlink(), "cache_directory")
    CACHE.mkdir(mode=0o700, exist_ok=True)
    pinned = CACHE / "rust-paseo"
    if current(pinned):
        return pinned
    common = subprocess.check_output(
        ["git", "rev-parse", "--path-format=absolute", "--git-common-dir"],
        cwd=ROOT, text=True, stderr=subprocess.DEVNULL)
    shared = Path(common.strip()).parent
    target = shared / "target/shared-dev"
    binary = target / "debug" / pinned.name
    if not current(binary):
        env = dict(os.environ, CARGO_INCREMENTAL="1", CARGO_TARGET_DIR=str(target),
                   RUST_PASEO_ISOLATE_HEAVY_WORKTREES="0")
        subprocess.run([shared / "scripts/cargo-queued", "build", "--locked", "--offline",
                        "-p", "paseo-cli", "--bin", pinned.name], cwd=ROOT, env=env, check=True,
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    # Pin a complete, revalidated copy before either launch, not a symlink to shared-dev.
    with tempfile.TemporaryDirectory(dir=CACHE) as tmp:
        copy = Path(tmp) / pinned.name
        before = binary.stat()
        shutil.copy2(binary, copy)
        shutil.copy2(binary.with_suffix(".d"), copy.with_suffix(".d"))
        require(os.path.samestat(before, binary.stat()) and current(copy), "worktree_binary")
        copy.replace(pinned)
        copy.with_suffix(".d").replace(pinned.with_suffix(".d"))
    return pinned


def ready(child, home):
    deadline = time.monotonic() + 15
    # The PID file advertises the bound listener while recovery can still
    # return 503. Only the foreground callback publishes a ready instance.
    data = bytearray()
    while not data.endswith(b"}\n"):
        require(child.poll() is None, "daemon_exited")
        left = deadline - time.monotonic()
        require(left > 0 and select.select([child.stdout], [], [], left)[0], "startup_timeout")
        chunk = os.read(child.stdout.fileno(), 4096)
        require(chunk and len(data) + len(chunk) <= 65536, "startup_output")
        data.extend(chunk)
    try:
        started = json.loads(data)
        record = json.loads((home / "paseo.pid").read_text())
    except (OSError, ValueError, RecursionError):
        raise ContractError("startup_output") from None
    require(isinstance(started, dict) and isinstance(record, dict)
            and started.get("action") == "started" and started.get("home") == str(home)
            and started.get("pid") == record.get("pid") == child.pid
            and isinstance(started.get("listen"), str)
            and started["listen"] == record.get("listen"), "startup_identity")
    endpoint = f'ws://{record["listen"]}/ws'
    host, port = local_endpoint(endpoint)  # loopback, never :0 or production
    require(record["listen"] == f"{host}:{port}", "listen_address")
    credential = home / "local-credential"
    meta = credential.lstat()
    require(stat.S_ISREG(meta.st_mode) and meta.st_size <= 256
            and meta.st_uid == os.getuid() and meta.st_mode & 0o077 == 0, "credential_file")
    token = credential.read_text().strip()
    require(re.fullmatch(r"[A-Za-z0-9_-]{43}", token), "credential_format")
    return Probe(child, port, token)


@contextmanager
def daemon(binary, home):
    env = {"HOME": str(home), "TMPDIR": str(home), "PATH": "/usr/bin:/bin"}
    child = subprocess.Popen(
        [binary, "--home", home, "daemon", "start", "--foreground", "--listen", "127.0.0.1:0", "--json"],
        cwd=home, env=env, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    try:
        yield ready(child, home)
        require(child.poll() is None, "unexpected_exit")
    finally:
        child.stdout.close()
        if child.poll() is None:
            child.terminate()
        try:
            child.wait(timeout=15)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait()
            raise ContractError("shutdown_timeout") from None
    require(child.returncode == 0, "shutdown_failed")


class Probe:
    def __init__(self, child, port, token):
        self.child, self.port, self.token = child, port, token
        self.denied = self.windows = 0

    def get(self, path, credentials):
        require(self.child.poll() is None, "daemon_exited")
        # Direct connections only: no environment proxies or redirects.
        conn = HTTPConnection("127.0.0.1", self.port, timeout=4)
        try:
            conn.putrequest("GET", path)
            for credential in credentials:
                conn.putheader("Authorization", "Bearer " + credential)
            conn.endheaders()
            with conn.getresponse() as response:
                body = response.read(65537)
                require(len(body) <= 65536 and response.getheader("Content-Length") == str(len(body)),
                        "response_size")
                require(self.token.encode() not in body, "credential_echo")
                require(response.getheader("Cache-Control") == "no-store", "cache_control")
                media = response.getheader("Content-Type")
                if credentials != [self.token]:
                    require(response.status == 401 and media == "application/json"
                            and body == b'{"error":"unauthorized"}', "auth_denial")
                    self.denied += 1
                    return
                require(response.status == 200, "endpoint_status")
                if path == "/metrics":
                    require(media == "text/plain; version=0.0.4; charset=utf-8", "metrics_media")
                    return parse_prometheus(body.decode())
                require(media == "application/json", "diagnostics_media")
                return parse_diagnostics(body.decode())
        finally:
            conn.close()

    def check_auth(self):
        wrong = "A" * 43 if self.token != "A" * 43 else "B" * 43
        for path in ("/metrics", "/diagnostics"):
            for credentials in ([], [wrong], [self.token, self.token]):
                self.get(path, credentials)

    def diagnostics(self):
        return self.get("/diagnostics", [self.token])

    def metrics(self):
        return self.get("/metrics", [self.token])

    def settled(self, sessions, requests, storage, previous=None):
        before, middle, after = self.diagnostics(), self.metrics(), self.diagnostics()
        check_window(before, middle, after)
        for snap in (before, middle, after):
            check_load(snap, sessions, requests, storage)
            require(snap.histograms == before.histograms, "unstable_histogram")
        if previous is not None:
            require(previous.histograms == before.histograms, "unexpected_observation")
        self.windows += 1
        return after

    async def exercise(self):
        session = await PaseoSession.connect(f"ws://127.0.0.1:{self.port}/ws", self.token)
        try:
            async def projects():
                reply = await session.request({"type": "project.list.request"})
                require(reply.get("projects") == [], "project_list")

            # Force a known difference on *both* sides of the text scrape. A client
            # listing is a control RPC, unlike the storage-backed project listings.
            before = self.diagnostics()
            await projects()
            clients = await session.request({"type": "daemon.clients.list.request", "observe": False,
                                             "includeInternal": True})
            require(isinstance(clients.get("sessions"), list) and len(clients["sessions"]) == 1,
                    "client_list")
            await projects()
            middle = self.metrics()
            await projects()
            after = self.diagnostics()
            check_window(before, middle, after)
            check_load(before, 1, 0, 0)
            check_load(middle, 1, 3, 2)
            check_load(after, 1, 4, 3)
            self.windows += 1
            loaded = self.settled(1, 4, 3, after)
        finally:
            await session.close()
        async with asyncio.timeout(5):
            while self.diagnostics().gauges["activeSessions"]:
                await asyncio.sleep(0.02)
        return self.settled(0, 4, 3, loaded)


def interrupt(signum, frame):
    # Let the daemon and temporary-home context managers unwind on cancellation.
    raise KeyboardInterrupt


def main():
    summary = {"ok": False, "daemon_starts": 0, "auth_denials": 0, "windows": 0}
    phase = "regression"
    try:
        import test_contract
        tests = unittest.defaultTestLoader.loadTestsFromModule(test_contract)
        result = tests.run(unittest.TestResult())
        require(result.testsRun and result.wasSuccessful() and not result.skipped, "offline_checks")
        summary["offline_tests"] = result.testsRun
        phase = "debug_build"
        binary = debug_cli()
        signal.signal(signal.SIGTERM, interrupt)
        with tempfile.TemporaryDirectory(dir=CACHE) as tmp:
            # Hold this inode for both starts even if another run refreshes the cache.
            executable = Path(tmp) / "rust-paseo"
            os.link(binary, executable)
            home = Path(tmp) / "home"
            home.mkdir(mode=0o700)
            previous = None
            for _ in range(2):
                phase = "startup"
                with daemon(executable, home) as probe:
                    summary["daemon_starts"] += 1
                    phase = "authorization"
                    probe.check_auth()
                    summary["auth_denials"] += probe.denied
                    phase = "initial_snapshot" if previous is None else "restart_reset"
                    fresh = probe.settled(0, 0, 0)
                    if previous is not None:
                        check_reset(previous, fresh)
                        summary["restart_reset"] = True
                    phase = "rpc_snapshots"
                    previous = asyncio.run(probe.exercise())
                    summary["windows"] += probe.windows
                    summary["requests_per_boot"] = previous.histograms["requests"].count
                    summary["storage_rpcs_per_boot"] = previous.storage
                    phase = "shutdown"
        summary["ok"] = True
    except (Exception, KeyboardInterrupt) as exc:
        # No subprocess output, tracebacks, endpoint data or exception values.
        summary["phase"] = phase
        summary["check"] = "contract_mismatch" if isinstance(exc, ContractError) else "execution_failed"
    print(json.dumps(summary, sort_keys=True))
    return 0 if summary["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
