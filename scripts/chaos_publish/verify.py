#!/usr/bin/env python3
"""Kill isolated writers at publication barriers and reconcile every resume with SQLite."""
from __future__ import annotations

from contextlib import contextmanager
import ctypes
import hashlib
import json
import os
from pathlib import Path
import select
import shutil
import signal
import subprocess
import sys
import tempfile
import time

from reconcile import Ledger, SEED, require

WORKER = Path(__file__).resolve().with_name("worker.py")
NO_LAUNCH = {"cli": 0, "daemon_starts": 0, "rejected": False}


def children(pid):
    return Path(f"/proc/{pid}/task/{pid}/children").read_text().split()


def reap_adopted():
    # Only after waiting for the writer. This single-threaded subreaper has no other
    # jobs. On timeout even detached grandchildren become our own waitable children.
    deadline = time.monotonic() + 5
    leaked = False
    while time.monotonic() < deadline:
        try:
            pid, _ = os.waitpid(-1, os.WNOHANG)
        except ChildProcessError:
            require(not leaked, "worker_left_descendants")
            return
        leaked = True
        if not pid:
            for child in map(int, children(os.getpid())):
                if os.waitpid(child, os.WNOHANG)[0] == 0:
                    os.kill(child, signal.SIGKILL)
            time.sleep(0.025)
    raise RuntimeError("descendant_cleanup_timeout")


@contextmanager
def worker(directory, stage):
    require(not children(os.getpid()), "expected_dedicated_supervisor")
    root = directory.parent
    command = [sys.executable, "-B", str(WORKER), stage, str(directory),
               "--binary", str(root / "rust-paseo"),
               "--seed", str(SEED), "--iterations", "2", "--burst-size", "2"]
    with tempfile.TemporaryDirectory(dir=root, prefix="worker-") as scratch:
        env = dict(PATH=os.defpath, HOME=scratch, TMPDIR=scratch, LANG="C.UTF-8")
        with subprocess.Popen(command, cwd=scratch, env=env, stdin=subprocess.PIPE,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                              start_new_session=True, bufsize=0) as child:
            try:
                yield child
            finally:
                if child.poll() is None:
                    child.terminate()  # give an in-flight harness a chance to shut down
                    try:
                        child.communicate(timeout=20)
                    except subprocess.TimeoutExpired:
                        child.kill()
                        child.wait(timeout=5)
                reap_adopted()


def wait_barrier(child, stage):
    deadline = time.monotonic() + (120 if stage == "after_commit" else 20)
    output = bytearray()
    while len(output) < 8192:
        left = deadline - time.monotonic()
        require(left > 0 and select.select([child.stdout], [], [], left)[0], f"{stage}_timeout")
        chunk = os.read(child.stdout.fileno(), 4096)
        require(chunk, f"{stage}_missed_barrier")
        output.extend(chunk)
        if output.endswith(b"\n"):
            events = [json.loads(line) for line in output.splitlines()]
            if events[-1]["event"] == "barrier":
                marker = events.pop()
                require(marker["stage"] == stage and not children(child.pid), "unsafe_barrier")
                return events, marker
    raise RuntimeError("event_overflow")


def files(directory):
    return {p.name: (p.stat().st_ino, p.read_bytes()) for p in directory.iterdir()
            if p.name != "state.sqlite3"}


def interrupt(directory, stage, build, previous=None, exported=None):
    before = files(directory) if previous else {}
    orphan = None
    with worker(directory, stage) as child:
        events, marker = wait_barrier(child, stage)
        ledger = Ledger.read(directory)
        visible = files(directory)
        if stage == "after_commit":
            require(not visible, "premature_report")
            ledger.check_commits(build, directory.name == "failed", events, marker)
        else:
            require(ledger == previous and not events and NO_LAUNCH.items() <= marker.items(),
                    "restarted_completed_round")
            new = (marker["inode"], exported)
            if stage == "before_replace":
                extra = visible.keys() - before.keys()
                require(len(extra) == 1, "missing_staged_file")
                orphan = directory / extra.pop()
                require(visible == {**before, orphan.name: new}, "non_atomic_stage")
            else:
                require(visible == {**before, "report.json": new}, "non_atomic_replace")
        child.kill()
        out, err = child.communicate(timeout=5)
        require(child.returncode == -signal.SIGKILL and not out and not err, "writer_not_killed")
    require(Ledger.read(directory) == ledger and files(directory) == visible, "changed_on_kill")
    if orphan is not None:
        # Even a torn orphan beside the opposite verdict must not be a recovery input.
        with orphan.open("r+b") as stream:
            stream.truncate(len(exported) // 2)
    return ledger


def resume(directory, ledger):
    failed = directory.name == "failed"
    with worker(directory, "resume") as child:
        out, err = child.communicate(timeout=20)
        require(child.returncode == int(failed) and not err, "wrong_resume_exit")
    events = [json.loads(line) for line in out.splitlines()]
    require(events == [
        {"event": "finished", "committed": ledger.count, "passed": not failed},
        {"event": "observed", **NO_LAUNCH}], "unexpected_resume_events")
    require(Ledger.read(directory) == ledger, "ledger_changed_on_resume")
    report = directory / "report.json"
    stats = ledger.check_report(report, failed)
    return report.read_bytes(), {**stats, "resume_cli_starts": events[-1]["cli"]}


def verify(binary, root):
    require(binary.is_file() and os.access(binary, os.X_OK), "invalid_binary")
    cli = root / "rust-paseo"
    shutil.copyfile(binary, cli)
    cli.chmod(0o700)
    with cli.open("rb") as stream:
        build = hashlib.file_digest(stream, "sha256").hexdigest()
    cases = {}
    for name in ("passed", "failed"):
        directory = root / name
        ledger = interrupt(directory, "after_commit", build)
        cases[name] = (ledger, *resume(directory, ledger))

    results = {}
    for name, (ledger, exported, stats) in cases.items():
        directory = root / name
        # A valid but stale v1 report with the *opposite* verdict must not win.
        stale = cases["failed" if name == "passed" else "passed"][1]
        for stage in ("before_replace", "after_replace"):
            (directory / "report.json").write_bytes(stale)
            interrupt(directory, stage, build, ledger, exported)
            require(resume(directory, ledger) == (exported, stats), "changed_export")
        require(resume(directory, ledger) == (exported, stats), "non_idempotent_resume")
        rows = [json.loads(raw) for _, raw in ledger.records]
        results[name] = {**stats, "rounds": ledger.count,
                         "report_sha256": hashlib.sha256(exported).hexdigest(),
                         "offline_peers": [r["resources"]["offline_peers"] for r in rows],
                         "elapsed_seconds": [r["elapsed_seconds"] for r in rows]}
    return {"ok": True, "scope": "process_crash_short_test", "cases": results,
            "barriers_per_case": ["after_commit", "before_replace", "after_replace"]}


def terminate(signum, _frame):
    # Unwind the worker and scratch contexts even when the supervisor is stopped.
    raise SystemExit(128 + signum)


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("usage: verify.py /path/to/rust-paseo")
    signal.signal(signal.SIGTERM, terminate)
    os.umask(0o077)
    require(ctypes.CDLL(None).prctl(36, 1, 0, 0, 0) == 0, "subreaper_unavailable")
    with tempfile.TemporaryDirectory(prefix="rp7f-publish-", dir="/tmp") as temp:
        result = verify(Path(sys.argv[1]), Path(temp))
    print(json.dumps(result, sort_keys=True))
