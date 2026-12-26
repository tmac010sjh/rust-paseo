"""Diagnostic only. Count pread64 requests on the restarted daemon after ready."""
from contextlib import ExitStack
import ctypes
import fcntl
import json
import os
from pathlib import Path
import struct
import subprocess
import sys
import tempfile

from audit import validate
from build import BASE, PIN, copy_pin, pin_metadata, revision, source
from fixture import CASES, Failure, check, history
from measure import HERE, STAGES, Trial, snapshot

PERF_SYSCALL = ctypes.CDLL(None, use_errno=True).syscall
PERF_SYSCALL.restype = ctypes.c_long
BLOCK = 8192
EVENT = Path("/sys/kernel/tracing/events/syscalls/sys_enter_pread64/id")


def tracepoint_id():
    try:
        return int(EVENT.read_text())
    except PermissionError:
        # Only read this kernel-assigned number as root. The profiler and daemon run as the user.
        return int(subprocess.check_output(["sudo", "-n", "/usr/bin/rg", "--no-config", "^[0-9]+$", str(EVENT)],
                                           stderr=subprocess.DEVNULL, timeout=5))


def counter(stack, tid, event, condition):
    # Linux perf_event_attr v0. Count only, no samples, no argument buffers.
    number = {"aarch64": 241, "x86_64": 298}.get(os.uname().machine)
    check(sys.platform == "linux" and number and sys.byteorder == "little" and struct.calcsize("P") == 8,
          "unsupported perf ABI")
    inherit_threads = (1 << 1) | (1 << 35)  # inherit | inherit_thread (CLONE_THREAD only)
    attr = struct.pack("=IIQQQQQ16x", 2, 64, event, 0, 0, 3, inherit_threads)
    # PERF_TYPE_TRACEPOINT, enabled/running times, all CPUs for this thread, FD_CLOEXEC.
    fd = PERF_SYSCALL(number, attr, tid, -1, -1, 8)
    check(fd >= 0, f"perf_event_open errno {ctypes.get_errno()}")
    stack.callback(os.close, fd)
    if condition:
        fcntl.ioctl(fd, 0x40082406, condition.encode() + b"\0")  # PERF_EVENT_IOC_SET_FILTER
    return fd


def read_count(fd):
    count, enabled, running = struct.unpack("=QQQ", os.read(fd, 24))
    check(enabled == running, "incomplete kernel counter coverage")
    return count


def attach(stack, pid, event, size):
    filters = {"pread64": "", "first": f"pos == 0 && count == {BLOCK}"}
    if size:
        offset = (size - 1) // BLOCK * BLOCK
        filters["last"] = f"pos == {offset} && count == {size - offset}"
    tasks = Path("/proc") / str(pid) / "task"
    threads = set(tasks.iterdir())
    counters = {key: [counter(stack, int(t.name), event, expr) for t in threads]
                for key, expr in filters.items()}
    check(threads and threads == set(tasks.iterdir()), "thread set changed during attachment")
    return counters


def profile(binary, directory, event, case, digest):
    count, rows = CASES[case]
    size = len(history(0, rows, case == "10k_cli"))
    sample = dict(case=case, diagnostic_sha256=digest)
    observations = []
    with tempfile.TemporaryDirectory(dir=directory) as tmp, ExitStack() as stack:
        counters = {}

        def read_counters(pid):
            if not observations:  # First mark follows ready and PID/executable verification.
                counters.update(attach(stack, pid, event, size))
            point = snapshot(pid)
            totals = {k: sum(map(read_count, fds)) for k, fds in counters.items()}
            observations.append(dict(totals, rchar=point["rchar"]))
            return point

        Trial(binary, Path(tmp)).measure(count, rows, sample, read_counters=read_counters)
    validate(sample)
    # Discard instrumented timings. These records cannot substitute for a formal sample.
    del sample["points"]
    deltas = {}
    for stage, before, after in zip((*STAGES[1:], "followup"), observations[:-1], observations[1:], strict=True):
        delta = {k: v - before[k] for k, v in after.items()}
        check(min(delta.values()) >= 0, "decreasing read counter")
        deltas[stage] = delta
    return dict(sample, target_bytes=size, after_ready=deltas)


def main():
    if len(sys.argv) != 1:
        sys.exit("usage: python3 -B scripts/restart_perf/profile_reads.py")
    head = revision()
    baseline = source(BASE)
    check(source(head) == baseline, "diagnostic requires frozen source")
    pin = pin_metadata(baseline)
    event = tracepoint_id()
    with tempfile.TemporaryDirectory(dir=HERE / ".local") as tmp:
        binary = Path(tmp) / "candidate"
        digest = copy_pin(PIN, binary, pin)
        for case in CASES:
            row = profile(binary, Path(tmp), event, case, digest)
            print(json.dumps(dict(scope="diagnostic-pread64", head=head, block=BLOCK, **row)), flush=True)


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        sys.exit(str(error) if isinstance(error, Failure) else type(error).__name__)
