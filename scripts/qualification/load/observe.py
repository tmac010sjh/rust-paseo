"""Linux observer for the dedicated qualification CLI (never a system-wide sweep)."""
from __future__ import annotations

import ctypes
import hashlib
import json
import math
import os
from pathlib import Path
import signal
import subprocess
import time

from bench_audit_stream_integrity import count, number, unique_object
from benchlib.process import isolated_env, sample_proc
from checks import FROZEN, RSS_WINDOW_END


def children(pid):
    # The driver creates the daemon on its main event-loop thread. Its CLI
    # children are short-lived; do not match a process just by executable name.
    path = Path(f"/proc/{pid}/task/{pid}/children")
    return [int(value) for value in path.read_text().split()]


def find_daemon(driver, binary, tmp):
    for pid in children(driver):
        proc = Path(f"/proc/{pid}")
        try:
            args = (proc / "cmdline").read_bytes().split(b"\0")
            if args[:2] != [os.fsencode(binary), b"--home"] or args[3:] != [
                    b"daemon", b"start", b"--foreground", b"--listen", b"127.0.0.1:0", b"--json", b""]:
                continue
            home = Path(os.fsdecode(args[2]))
            if (home.name != "paseo" or home.parent.parent != tmp
                    or not home.parent.name.startswith("paseo-rust-probe-")
                    or not (home.parent / ".bench-owned").is_file()
                    or not binary.samefile(proc / "exe")):
                raise ValueError("invalid_owned_daemon")
            return pid, home.parent
        except (FileNotFoundError, ProcessLookupError):
            # A short-lived CLI can exit after enumeration, even after
            # cmdline was opened. No daemon identity has been accepted yet.
            continue
    return None


def enable_subreaper():
    # CLI has no other children. Linux reparents even setsid() grandchildren
    # here if the driver/daemon exits without reaping them.
    if children(os.getpid()) or ctypes.CDLL(None).prctl(36, 1, 0, 0, 0) != 0:  # PR_SET_CHILD_SUBREAPER
        raise RuntimeError("subreaper_unavailable")


def live_executable(pid, binary):
    """Pin the running inode while hashing it, even if a path gets replaced."""
    with Path(f"/proc/{pid}/exe").open("rb") as stream:
        identity = os.fstat(stream.fileno())
        if not os.path.samestat(identity, binary.stat()):
            raise ValueError("invalid_owned_daemon")
        return identity, hashlib.file_digest(stream, "sha256").hexdigest()


class DescendantError(RuntimeError):
    def __init__(self, reason, counts):
        super().__init__(reason)
        self.counts = counts


def reap_leftovers():
    """Classify at first wait after the driver exits, including later adoptions."""
    counts = {"exited": 0, "running": 0}
    running = set()
    deadline = time.monotonic() + 5
    while True:
        try:
            pid, _ = os.waitpid(-1, os.WNOHANG)
        except ChildProcessError:
            return counts
        if pid:
            if pid in running:
                running.remove(pid)
            else:
                counts["exited"] += 1
            continue
        for adopted in children(os.getpid()):
            # A new child may already be waitable since the waitpid(-1) above.
            # We are the sole waiter, so its PID stays ours until we reap it.
            if adopted not in running:
                if os.waitpid(adopted, os.WNOHANG)[0]:
                    counts["exited"] += 1
                    continue
                running.add(adopted)
                counts["running"] += 1
            elif time.monotonic() < deadline:
                continue
            try:
                os.kill(adopted, signal.SIGKILL if time.monotonic() >= deadline else signal.SIGTERM)
            except ProcessLookupError:
                pass
        if time.monotonic() > deadline + 2:
            raise DescendantError("unreaped_descendants", counts)
        time.sleep(.05)


class PeerObserver:
    """Read atomic peer heartbeats independently of the driver's event loop."""

    def __init__(self):
        self.pids = {}
        self.samples = []

    def read(self, root, index, epoch):
        try:
            path = root / f"peer-state-{index}.json"
            if path.is_symlink():
                return None
            state = json.loads(path.read_bytes(), object_pairs_hook=unique_object)
            pid, emitted, updated = state["pid"], state["emitted"], state["updated"]
            if (not count(state["agent"]) or state["agent"] != index or not count(pid) or not pid
                    or not count(emitted) or not emitted or number(updated) is None
                    or state["phase"] != "emitting" or state["thread_alive"] is not True
                    or state["error_code"] is not None):
                return None
            if index not in self.pids and pid not in self.pids.values():
                self.pids[index] = pid
            if self.pids.get(index) != pid:
                return None
            return [emitted, updated - epoch]
        except (OSError, KeyError, TypeError, ValueError, ArithmeticError, RecursionError):
            # Retain the missing sample. Keep observing through recovery and cleanup.
            return None

    def sample(self, root, epoch, wall):
        at = wall - epoch
        if FROZEN["warmup"] <= at < RSS_WINDOW_END:
            states = [self.read(root, i, epoch) for i in range(FROZEN["agents"])]
            end = time.monotonic() - epoch
            # The daemon may already be shutting down if this read crossed the end.
            self.samples.append([at, end, states if end < RSS_WINDOW_END else []])


def observe(driver, binary, tmp):
    start = time.monotonic()
    daemon = epoch = ticks = identity = digest = None
    points = []
    peers = PeerObserver()
    while driver.poll() is None:
        if time.monotonic() - start > 480:
            raise ValueError("benchmark_timeout")
        if daemon is None:
            daemon = find_daemon(driver.pid, binary, tmp)
        timeout = .5 if daemon else .05
        if daemon:
            pid, root = daemon
            sample = sample_proc(pid)
            if sample is not None:
                if ticks is None:
                    ticks = sample.start_ticks
                    identity, digest = live_executable(pid, binary)
                if (ticks != sample.start_ticks or not os.path.samestat(identity, binary.stat())
                        or not os.path.samestat(identity, os.stat(f"/proc/{pid}/exe"))):
                    raise ValueError("daemon_replaced")
                points.append((sample.wall, sample.rss_mib))
                gate = root / "stream-epoch"
                if epoch is None and gate.exists():
                    epoch = float(gate.read_text())
                    if not math.isfinite(epoch) or epoch < start:
                        raise ValueError("invalid_stream_epoch")
                if epoch is not None:
                    peers.sample(root, epoch, sample.wall)
                # Take a sample at the full-window boundary rather than sleeping
                # past it into shutdown on fast candidates.
                if epoch is not None and sample.wall < epoch + RSS_WINDOW_END:
                    timeout = max(0, min(timeout, epoch + RSS_WINDOW_END - time.monotonic()))
            elif epoch is not None and time.monotonic() < epoch + RSS_WINDOW_END:
                raise ValueError("daemon_sample_missing")
        try:
            driver.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            pass
    return {
        "driver_wall_seconds": time.monotonic() - start,
        "owned_exe_verified": digest is not None,
        "live_binary_sha256": digest,
        "probe_root_removed": daemon is not None and not daemon[1].exists(),
        # Use the peer barrier, not startup/idle, to anchor the load tail.
        "rss_since_stream_epoch": [[t - epoch, rss] for t, rss in points] if epoch else [],
        "peer_progress": peers.samples,
    }


def stop_child(child, grace):
    """Let an owned driver stop its own sessions before last-resort cleanup."""
    if child.poll() is None:
        child.terminate()
        try:
            child.wait(timeout=grace)
        except subprocess.TimeoutExpired:
            child.kill()
            child.wait()


def run_observed(command, binary, cwd):
    enable_subreaper()
    env = isolated_env(binary.parent)
    env["PATH"] = "/usr/bin:/bin"
    with subprocess.Popen(command, cwd=cwd, env=env, stdin=subprocess.DEVNULL,
                          stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                          start_new_session=True) as driver:
        try:
            evidence = observe(driver, binary, Path(env["TMPDIR"]))
        finally:
            stop_child(driver, 10)  # bench_high_concurrency handles SIGTERM in its event loop.
            counts = reap_leftovers()
        evidence.update(orphan_counts=counts, no_orphans=not any(counts.values()))
        return driver.returncode, evidence
