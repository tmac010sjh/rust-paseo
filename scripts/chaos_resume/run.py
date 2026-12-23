#!/usr/bin/env python3
"""Run an isolated chaos campaign; repeat the same invocation with --resume to continue."""
from __future__ import annotations

import argparse
import ctypes
import hashlib
import json
import math
import os
from pathlib import Path
import shutil
import signal
import sqlite3
import sys
import tempfile
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from benchlib.integrity import atomic_epoch
from chaos import harness
from chaos_resume.checkpoint import CheckpointError, locked_directory, open_campaign


def sha256(path: Path) -> str:
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def emit(event, **data):
    print(json.dumps({"event": event, **data}), flush=True)


class OfflineRound(harness.IsolatedRun):
    """Use the fixture's gate and observe its counters before run_once removes its root."""

    def corrupt_timeline_recovery(self, home):
        # Hold the new peer's first delta until the CLI has read the partial tail.
        (home.parent / "stream-epoch").unlink()
        self.append_verified = False
        phase = super().corrupt_timeline_recovery(home)
        phase["offline_append_verified"] = self.append_verified
        if not self.append_verified:
            phase["status"] = "failed"
        return phase

    def command(self, home, args, timeout=30):
        result = super().command(home, args, timeout)
        if args[0] == "logs" and not (home.parent / "stream-epoch").exists():
            # turn_canceled is a broadcast, not a durable append. Wait for a real
            # provider row before returning to the harness's stop/tail check.
            timeline = home / "timelines" / f"{args[1]}.jsonl"
            prior_lines = timeline.read_bytes().count(b"\n")
            atomic_epoch(home.parent, time.monotonic())
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                data = timeline.read_bytes()
                if data.endswith(b"\n") and data.count(b"\n") > prior_lines:
                    try:
                        self.append_verified = all(isinstance(json.loads(line), dict)
                                                   for line in data.splitlines())
                    except ValueError:
                        self.append_verified = False
                    break
                time.sleep(0.025)
        return result

    def cleanup_daemon(self, home, port):
        clean = super().cleanup_daemon(home, port)
        self.home = home
        events = home.parent / "peer-processes.jsonl"
        self.peer_pids = set()
        self.prompts = 0
        if events.exists():
            for line in events.read_text().splitlines():
                entry = json.loads(line)
                if entry["kind"] == "spawn":
                    self.peer_pids.add(entry["pid"])
                elif entry["kind"] == "prompt":
                    self.prompts += 1
        return clean


def reap_children() -> int:
    # Only called in this dedicated subreaper, after all harness CLI workers joined.
    deadline = time.monotonic() + 5
    count = 0
    while True:
        try:
            pid, _ = os.waitpid(-1, os.WNOHANG)
        except ChildProcessError:
            return count
        if pid:
            count += 1
        elif time.monotonic() >= deadline:
            raise CheckpointError("descendants_still_running")
        else:
            time.sleep(0.025)


def run_round(binary, plan, number):
    runner = OfflineRound(binary, plan["seed"], plan["burst_size"])
    # Keep the campaign seed in the v1 report, but do not replay earlier draws.
    runner.rng.seed(f'{runner.seed}:{number}')
    try:
        report = runner.run_once()
    finally:
        reaped = reap_children()
    if runner.home.exists() or not runner.peer_pids or not runner.prompts:
        raise CheckpointError("isolation_evidence_missing")
    report["round"] = number
    report["resources"].update(offline_peers=len(runner.peer_pids), offline_prompts=runner.prompts,
                               reaped_children=reaped, descendants_after=0)
    return report


def execute(args):
    if (args.iterations < 1 or not 1 <= args.burst_size <= 64
            or not 0 <= args.duration_hours <= 168
            or not math.isfinite(args.interval_seconds) or args.interval_seconds < 0):
        raise CheckpointError("invalid_parameters")
    if not args.binary.is_file() or not os.access(args.binary, os.X_OK):
        raise CheckpointError("invalid_binary")

    stop = 0

    def request_stop(signum, _frame):
        nonlocal stop
        stop = signum

    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)
    # PR_SET_CHILD_SUBREAPER: even the detached daemons from `daemon start`
    # are ours to wait for. Never signal a PID taken from a saved checkpoint.
    if ctypes.CDLL(None).prctl(36, 1, 0, 0, 0) != 0:
        raise CheckpointError("subreaper_unavailable")
    os.umask(0o077)
    with locked_directory(args.checkpoint, args.resume) as directory, \
            tempfile.TemporaryDirectory(prefix="rp6r-", dir="/tmp") as scratch:
        # Do not pass provider settings, proxies or credentials to subprocesses.
        os.environ.clear()
        os.environ.update(PATH=os.defpath, HOME=scratch, TMPDIR=scratch, LANG="C.UTF-8")
        tempfile.tempdir = scratch
        plan = {"version": 1, "binary_sha256": sha256(args.binary),
                "harness_sha256": sha256(Path(harness.__file__)),
                "peer_sha256": sha256(harness.PI_PEER), "seed": args.seed,
                "burst_size": args.burst_size, "iterations": args.iterations,
                "duration_hours": args.duration_hours, "interval_seconds": args.interval_seconds}
        with open_campaign(directory, plan, args.resume) as campaign:
            # Rejected and already finished campaigns need no executable copy.
            binary = Path(scratch) / "rust-paseo"
            if not campaign.complete:
                shutil.copyfile(args.binary, binary)
                if sha256(binary) != plan["binary_sha256"]:
                    raise CheckpointError("build_changed_during_copy")
                binary.chmod(0o700)
            while not campaign.complete:
                if stop:
                    emit("interrupted", committed=campaign.count)
                    return 128 + stop
                number = campaign.count + 1
                emit("started", number=number)
                report = run_round(binary, plan, number)
                campaign.commit(report)
                failed = [p["name"] for p in report["scenarios"] if p["status"] != "passed"]
                emit("committed", number=number, elapsed_ms=campaign.elapsed_ms, failed=failed)
                if not campaign.complete:
                    deadline = time.monotonic() + args.interval_seconds
                    while not stop and (remaining := deadline - time.monotonic()) > 0:
                        time.sleep(min(remaining, 0.1))
            campaign.publish(directory)
            emit("finished", committed=campaign.count, passed=campaign.passed)
            return 0 if campaign.passed else 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--checkpoint", type=Path, required=True, help="private campaign directory")
    parser.add_argument("--resume", action="store_true", help="require an existing matching checkpoint")
    parser.add_argument("--seed", type=int, required=True)
    parser.add_argument("--burst-size", type=int, default=8)
    parser.add_argument("--iterations", type=int, default=1, help="minimum completed rounds")
    parser.add_argument("--duration-hours", type=float, default=0.0, help="minimum active hours (0..168)")
    parser.add_argument("--interval-seconds", type=float, default=0.0, help="interruptible gap between rounds")
    args = parser.parse_args()
    try:
        return execute(args)
    except (CheckpointError, harness.ChaosError) as exc:
        emit("error", code=str(exc))
    except (OSError, sqlite3.Error, ValueError, TypeError, KeyError, OverflowError) as exc:
        emit("error", code=type(exc).__name__)
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
