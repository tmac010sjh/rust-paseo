#!/usr/bin/env python3
"""Check real foreground daemon election and succession in one disposable home."""

from contextlib import contextmanager
from datetime import datetime
import fcntl
import json
import os
from pathlib import Path
import select
import signal
import stat
import subprocess as sp
import sys
import tempfile
import time

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from artifact_pin.pin import pinned_cli


SOURCE = Path("/home/ubuntu/ws/project/rust-paseo/target/shared-dev/debug/rust-paseo")
TIMEOUT = 15
MAX_RECORD = 16 * 1024
interrupted = False


class Failure(Exception):
    """Only fixed check names may appear in the report."""


def interrupt(signum, frame):
    # Defer cancellation across Popen/cleanup so no child can escape registration.
    global interrupted
    interrupted = True


def require(condition, check):
    if interrupted:
        raise Failure("interrupted")
    if not condition:
        raise Failure(check)


def read_chunk(child, limit, deadline):
    readable, _, _ = select.select([child.stdout], [], [], max(0, deadline - time.monotonic()))
    require(readable, "startup timeout")
    chunk = os.read(child.stdout.fileno(), limit)
    require(chunk, "early EOF")
    return chunk


def started(child, home, deadline):
    data = b""
    while len(data) < MAX_RECORD:
        data += read_chunk(child, MAX_RECORD - len(data), deadline)
        try:
            info = json.loads(data)
        except json.JSONDecodeError:
            continue  # --json can be pretty printed across several reads.
        require(info["action"] == "started" and info["home"] == str(home)
                and info["pid"] == child.pid, "foreground ready identity")
        return info
    raise Failure("oversize ready output")


def race(pair, deadline):
    # Both shells must have reached the gate before either can exec the CLI.
    for child in pair:
        require(read_chunk(child, 1, deadline) == b".", "start gate")
    for child in pair:
        child.stdin.write(b"go\n")
    while True:
        live = [child for child in pair if child.poll() is None]
        require(live, "both contenders exited")
        if len(live) == 1:
            winner = live[0]
            loser = next(child for child in pair if child is not winner)
            return winner, loser
        require(time.monotonic() < deadline, "both contenders still running")
        time.sleep(0.01)


def check_loser(child, ready, *, contested):
    out, err = child.communicate(timeout=TIMEOUT)
    if contested and child.returncode == 1:
        require(not out and json.loads(err)["error"]["code"] == "DAEMON_SERVE_FAILED",
                "unexpected contention error")
        return "DAEMON_SERVE_FAILED"
    require(child.returncode == 0 and not err, "loser exit")
    info = json.loads(out)
    require(info["action"] == "already_running" and all(
        info[key] == ready[key] for key in ("home", "pid", "listen")), "wrong existing daemon")
    return "already_running"


def private_file(path):
    meta = path.lstat()
    require(stat.S_ISREG(meta.st_mode) and stat.S_IMODE(meta.st_mode) == 0o600
            and meta.st_uid == os.geteuid(), "private regular file")
    return meta


def snapshot(path):
    meta = private_file(path)
    require(0 < meta.st_size <= MAX_RECORD, "discovery size")
    return meta.st_dev, meta.st_ino, meta.st_ctime_ns, path.read_bytes()


def owner(child, binary, ready, raw):
    require(child.poll() is None, "owner exited")
    proc = Path(f"/proc/{child.pid}")
    require((proc / "exe").samefile(binary), "unexpected executable")
    # Field 22 is starttime; comm itself may contain spaces and parentheses.
    fields = (proc / "stat").read_text().rsplit(") ", 1)[1].split()
    record = json.loads(raw)
    require(fields[0] not in ("Z", "X", "T", "t") and record["pid"] == child.pid
            and record["uid"] == proc.stat().st_uid == os.geteuid()
            and record["processStartTicks"] == fields[19]
            and record["bootId"] == Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
            "discovery process identity")
    require(record["hostname"] == Path("/etc/hostname").read_text().strip()
            and datetime.fromisoformat(record["startedAt"]).tzinfo is not None
            and isinstance(record["serverId"], str) and record["serverId"], "discovery metadata")
    port = int(ready["listen"].split(":")[-1])
    require(0 < port <= 65535 and port != 6767 and "unixSocket" not in record
            and record["listen"] == ready["listen"] == f"127.0.0.1:{port}", "loopback endpoint")
    return record


class Election:
    def __init__(self, binary, root, report):
        self.report = report
        self.binary = binary
        self.home = root / "home"
        self.home.mkdir(mode=0o700)
        (self.home / "config.json").write_text('{"daemon":{"relay":{"enabled":false}}}')
        (root / "bin").mkdir()
        self.options = dict(cwd=root, start_new_session=True, env={
            "HOME": str(root), "PASEO_HOME": str(self.home), "TMPDIR": str(root),
            "PATH": str(root / "bin"), "LC_ALL": "C",
        })
        self.cli = [binary, "--home", self.home, "--json", "daemon"]
        self.pid = self.home / "paseo.pid"
        self.lock = self.home / "paseo.pid.lock"
        self.lock_id = None

    @contextmanager
    def foreground(self, *, gated=False):
        command = [*self.cli, "start", "--foreground", "--listen", "127.0.0.1:0", "--timeout", "10"]
        if gated:
            # Only builtins before exec; the PID and direct parent stay unchanged.
            command = ["/bin/sh", "-c", 'printf .; read -r go && exec "$@" </dev/null',
                       "election", *command]
        with sp.Popen(command, **self.options, stdin=sp.PIPE if gated else sp.DEVNULL,
                      stdout=sp.PIPE, stderr=sp.PIPE, bufsize=0) as child:
            try:
                yield child
            finally:
                # Failure path only. Never signal a PID selected from discovery.
                if child.poll() is None:
                    child.terminate()
                    try:
                        child.wait(timeout=TIMEOUT)
                    except sp.TimeoutExpired:
                        child.kill()
                        child.wait(timeout=5)

    def check_lock(self, *, held):
        meta = private_file(self.lock)
        identity = (meta.st_dev, meta.st_ino)
        if self.lock_id is None:
            self.lock_id = identity
        require(self.lock_id == identity, "sidecar replaced")
        with self.lock.open("rb") as stream:
            try:
                fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                require(held, "sidecar still held")
            else:
                require(not held, "sidecar not held")

    def probe(self, child, ready, baseline):
        require(snapshot(self.pid) == baseline, "discovery changed")
        record = owner(child, self.binary, ready, baseline[-1])
        self.check_lock(held=True)
        result = sp.run([*self.cli, "status"], **self.options, stdin=sp.DEVNULL,
                        capture_output=True, timeout=TIMEOUT)
        require(result.returncode == 0 and not result.stderr, "status exit")
        status = json.loads(result.stdout)
        # Only daemon.get_status.response supplies workerPid, not local PID or hello.
        require(status["localDaemon"] == "running" and status["connectedDaemon"] == "reachable"
                and status["workerPid"] == child.pid and status["daemonNode"] == str(self.binary)
                and status["home"] == str(self.home) and all(status[key] == record[key]
                    for key in ("serverId", "pid", "listen", "startedAt", "hostname")),
                "status RPC identity")
        require(child.poll() is None and snapshot(self.pid) == baseline, "owner lost after RPC")
        self.report["status_rpcs"] += 1
        return record["serverId"]

    def shutdown(self, child):
        require(child.poll() is None, "premature exit")
        child.terminate()
        out, err = child.communicate(timeout=TIMEOUT)
        require(child.returncode == 0 and not out and not err, "unclean shutdown")
        require(not os.path.lexists(self.pid), "stale discovery")
        self.check_lock(held=False)

    def run(self):
        self.report["phase"] = "race"
        with self.foreground(gated=True) as a, self.foreground(gated=True) as b:
            deadline = time.monotonic() + TIMEOUT
            winner, loser = race((a, b), deadline)
            ready = started(winner, self.home, deadline)
            self.report["race_loser"] = check_loser(loser, ready, contested=True)
            self.report["phase"] = "winner"
            baseline = snapshot(self.pid)
            server_id = self.probe(winner, ready, baseline)
            # The first loser can exit before ready publication. Also test the
            # already-published case with an exact before/after snapshot.
            self.report["phase"] = "ready_retry"
            with self.foreground() as retry:
                self.report["ready_retry"] = check_loser(retry, ready, contested=False)
            self.probe(winner, ready, baseline)
            self.report["phase"] = "winner_shutdown"
            self.shutdown(winner)

        self.report["phase"] = "succession"
        with self.foreground() as successor:
            require(successor.pid != winner.pid, "same successor PID")
            ready = started(successor, self.home, time.monotonic() + TIMEOUT)
            require(self.probe(successor, ready, snapshot(self.pid)) == server_id,
                    "home server identity changed")
            self.report["phase"] = "successor_shutdown"
            self.shutdown(successor)


def main():
    signal.signal(signal.SIGINT, interrupt)
    signal.signal(signal.SIGTERM, interrupt)
    report = {"ok": False, "phase": "pin", "status_rpcs": 0}
    try:
        with tempfile.TemporaryDirectory(prefix="paseo-election-", dir="/tmp") as directory:
            root = Path(directory)
            with pinned_cli(SOURCE, parent=root) as cli:
                report.update(sha256=cli.sha256, size=cli.size)
                Election(cli.path, root, report).run()
        require(not interrupted, "interrupted")
        report.update(ok=True, phase="complete")
    except Exception as error:
        report["reason"] = str(error) if isinstance(error, Failure) else type(error).__name__
    print(json.dumps(report))
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
