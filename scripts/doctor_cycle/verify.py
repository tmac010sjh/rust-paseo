#!/usr/bin/env python3
"""Exercise doctor across real foreground daemon boots in one private Linux home."""

import argparse
import json
import os
from pathlib import Path
import select
import signal
import socket
import stat
import subprocess as sp
import sys
import tempfile
import time
from contextlib import contextmanager


MARKER = "doctor-cycle-private-marker"
LOOPBACK = "127.0.0.1"
PROCESS = {
    "absent": ("ok", "no daemon instance"),
    "live": ("ok", "alive"),
    "stale": ("warning", "stale"),
    "invalid": ("warning", "invalid"),
    "incomplete": ("warning", "incomplete"),
}


class Mismatch(Exception):
    """Only carry fixed check names, never subprocess output or file contents."""


def require(condition, check):
    if not condition:
        raise Mismatch(check)


def identity(child):
    require(child.poll() is None, "child exited")
    proc = Path(f"/proc/{child.pid}")
    # Field 3 follows the final ')' of comm; field 22 is starttime.
    fields = (proc / "stat").read_text().rsplit(") ", 1)[1].split()
    require(fields[0] not in ("Z", "X", "T", "t"), "child stopped")
    return {"pid": child.pid, "uid": proc.stat().st_uid, "processStartTicks": fields[19],
            "bootId": Path("/proc/sys/kernel/random/boot_id").read_text().strip()}


def snapshot(root):
    # Ignore read-induced atime, but detect even same-content rewrites and replacements.
    files = {}
    for path in root.rglob("*"):
        st = path.lstat()
        require(stat.S_ISDIR(st.st_mode) or stat.S_ISREG(st.st_mode), "unexpected file type")
        files[path.relative_to(root)] = (st.st_ino, st.st_mode, st.st_mtime_ns, st.st_ctime_ns,
                                         path.read_bytes() if stat.S_ISREG(st.st_mode) else None)
    return files


@contextmanager
def damaged(path, text):
    # Restore the same inode before graceful shutdown; isolate each damaged sample.
    original = path.read_bytes() if path.exists() else None
    path.write_text(text)
    try:
        yield
    finally:
        if original is None:
            path.unlink(missing_ok=True)
        else:
            path.write_bytes(original)


@contextmanager
def owned(command, options):
    # Never select a signal target from the (deliberately damaged) PID file.
    with sp.Popen(command, **options, stdout=sp.PIPE, stderr=sp.DEVNULL) as child:
        try:
            yield child
        finally:
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(timeout=15)
                except sp.TimeoutExpired:
                    child.kill()
                    child.wait(timeout=5)
                    raise Mismatch("shutdown timeout") from None


def ready(child, home):
    deadline = time.monotonic() + 15
    data = b""
    while select.select([child.stdout], [], [], max(0, deadline - time.monotonic()))[0]:
        part = os.read(child.stdout.fileno(), 16384)
        require(part and len(data) + len(part) <= 16384, "foreground readiness")
        data += part
        try:
            info = json.loads(data)
        except json.JSONDecodeError:
            continue
        record = json.loads((home / "paseo.pid").read_bytes())
        require(info["action"] == "started" and info["pid"] == child.pid
                and info["home"] == str(home), "foreground owner")
        require(identity(child).items() <= record.items(), "PID identity")
        port = int(info["listen"].split(":")[-1])
        require(0 < port <= 65535 and port != 6767 and not record.get("unixSocket")
                and record["listen"] == info["listen"] == f"{LOOPBACK}:{port}", "loopback listener")
        require((home / "local-credential").read_bytes().strip(), "missing credential")
        return port
    raise Mismatch("startup timeout")


def check_report(result, home, process, online, broken):
    require(result.returncode == int(bool(broken)), "doctor exit code")
    require(not result.stderr, "unexpected stderr")
    require(MARKER.encode() not in result.stdout and LOOPBACK.encode() not in result.stdout,
            "private data in report")
    credential = home / "local-credential"
    if credential.exists():
        require(credential.read_bytes().strip() not in result.stdout, "credential in report")
    report = json.loads(result.stdout)
    require(report["ok"] is (not broken), "report ok")
    checks = {row["name"]: row for row in report["checks"]}
    require(len(report["checks"]) == 6 and set(checks) == {
        "home", "processes", "disk", "providers", "daemon", "relay"}, "unique checks")
    require(all(isinstance(row["message"], str) and row["message"].strip()
                for row in checks.values()), "check messages")
    local = checks["home"]["details"]
    require(local["path"] == str(home) and local.get("file") == broken, "home details")
    status, fragment = PROCESS[process]
    require(fragment in checks["processes"]["message"].lower(), "process diagnosis")
    disk = checks["disk"]["details"]
    free, total = disk["availableBytes"], disk["totalBytes"]
    require(type(free) is type(total) is int and 0 <= free <= total and total > 0, "disk bytes")
    require(checks["providers"]["details"] == {"found": [], "missing": ["pi", "claude", "codex", "opencode"]},
            "isolated provider PATH")
    expected = {
        "home": "error" if broken else "ok", "processes": status,
        "disk": "warning" if free < 2**30 or free * 100 < total * 5 else "ok",
        "providers": "warning", "daemon": "skipped", "relay": "skipped",
    }
    daemon = checks["daemon"].get("details")
    relay = checks["relay"].get("details")
    if online == "live":
        expected.update(daemon="ok", relay="ok")
        require(daemon["protocolVersion"] == 1 and daemon["statusRpc"] is True
                and daemon["version"], "status RPC")
        require(relay["enabled"] is False and relay["connected"] in (False, None), "relay disabled")
    elif online:
        expected["daemon"] = "warning"
        if online == "crashed" and daemon is None:
            require("time limit" in checks["daemon"]["message"], "stale endpoint timeout")
        else:
            category = "unreachable" if online == "crashed" else online
            require(daemon == {"category": category}, "daemon diagnosis")
        require(relay is None, "relay unavailable")
    else:
        require(daemon is None and relay is None, "offline details")
    for name, value in expected.items():
        require(checks[name]["status"] == value, f"{name} status")
    # Disk free space can legitimately change between the two invocations.
    return [checks[name] for name in ("home", "processes", "providers")] + [total]


class Cycle:
    def __init__(self, binary, root):
        self.root = root
        self.home = root / "home"
        self.home.mkdir(mode=0o700)
        (root / "bin").mkdir()
        self.options = dict(cwd=root, stdin=sp.DEVNULL, env={
            "HOME": str(root), "TMPDIR": str(root), "PATH": str(root / "bin"),
        })
        self.cli = [binary, "--home", self.home]
        self.start = self.cli + ["daemon", "start", "--foreground", "--json", "--listen", f"{LOOPBACK}:0"]
        self.passed = []
        self.phase = "setup"

    def pair(self, name, process, online, *, daemon=None, broken=None, stale=None):
        children = [self.bystander] + ([daemon] if daemon else [])
        owners = [identity(child) for child in children]
        local = []
        for mode in ("online", "offline"):
            self.phase = f"{name}/{mode}"
            args = self.cli + ["doctor", "--json"]
            if mode == "offline":
                args.append("--offline")
                if stale:
                    # The dead owner's port is ours now. Any offline connect will queue here.
                    stale.listen(1)
            before = snapshot(self.root)
            result = sp.run(args, **self.options, capture_output=True, timeout=8)
            require(snapshot(self.root) == before, "doctor changed files")
            require([identity(child) for child in children] == owners, "changed child identity")
            if stale and mode == "offline":
                require(not select.select([stale], [], [], 0)[0], "offline connected")
            local.append(check_report(result, self.home, process,
                                      online if mode == "online" else None, broken))
        require(local[0] == local[1], "online/offline local disagreement")
        self.passed.append(name)

    def run(self, bystander, relay):
        self.bystander = bystander
        self.pair("unstarted", "absent", "not_running")
        pid = self.home / "paseo.pid"
        config = self.home / "config.json"
        keypair = self.home / "daemon-keypair.json"
        malformed = json.dumps({"marker": MARKER})[:-1]
        endpoint = f"{LOOPBACK}:{relay.getsockname()[1]}"
        config.write_text(json.dumps({"marker": MARKER, "daemon": {
            "relay": {"enabled": False, "endpoint": endpoint}}}))
        self.phase = "first start"
        with owned(self.start, self.options) as first:
            port = ready(first, self.home)
            old = pid.read_bytes()
            self.pair("running", "live", "live", daemon=first)
            self.phase = "crash"
            first.kill()
            require(first.wait(timeout=5) == -signal.SIGKILL and pid.read_bytes() == old,
                    "expected stale PID after SIGKILL")

        with socket.socket() as stale:
            # Reserve without listening for the online probe; never contact a new owner.
            stale.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            stale.bind((LOOPBACK, port))
            self.pair("crashed", "stale", "crashed", stale=stale)
            self.phase = "restart"
            with owned(self.start, self.options) as second:
                require(ready(second, self.home) != port and second.pid != first.pid, "new owner")
                self.pair("restarted", "live", "live", daemon=second)
                # Keep the real, reachable endpoint but point the record at an unrelated
                # live child with a wrong start time. Process and RPC evidence must diverge.
                wrong = identity(bystander)
                wrong["processStartTicks"] = str(int(wrong["processStartTicks"]) + 1)
                with damaged(pid, json.dumps({**json.loads(pid.read_bytes()), **wrong})):
                    self.pair("pid-reuse", "stale", "live", daemon=second)
                # A local error must not suppress a successful online status check.
                with damaged(keypair, malformed):
                    self.pair("bad-daemon-keypair", "live", "live", daemon=second, broken=keypair.name)
                self.phase = "shutdown"
            require(second.returncode == 0 and not pid.exists(), "graceful shutdown")

        self.pair("stopped", "absent", "not_running")
        with damaged(pid, malformed):
            self.pair("bad-pid", "invalid", "unreachable")
        with damaged(pid, json.dumps({"pid": bystander.pid})):
            self.pair("partial-pid", "incomplete", "not_running")
        with damaged(config, malformed):
            self.pair("bad-config", "absent", "not_running", broken=config.name)
        require(not select.select([relay], [], [], 0)[0], "disabled relay contacted")


def interrupt(signum, frame):
    raise KeyboardInterrupt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    args = parser.parse_args()
    signal.signal(signal.SIGTERM, interrupt)
    cycle = None
    try:
        with tempfile.TemporaryDirectory(prefix="doctor-cycle-", dir="/tmp") as tmp:
            cycle = Cycle(args.binary.resolve(strict=True), Path(tmp))
            with socket.create_server((LOOPBACK, 0)) as relay, \
                    owned(["/bin/sleep", "120"], cycle.options) as bystander:
                cycle.run(bystander, relay)
    except (Exception, KeyboardInterrupt) as exc:
        print(json.dumps({"ok": False, "phase": cycle.phase if cycle else "setup",
                          "reason": str(exc) if isinstance(exc, Mismatch) else type(exc).__name__}))
        return 1
    print(json.dumps({"ok": True, "scenarios": cycle.passed, "reports": len(cycle.passed) * 2}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
