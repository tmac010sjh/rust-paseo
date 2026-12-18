#!/usr/bin/env python3
"""Three serial, isolated processes per implementation; Linux post-exec VmHWM.
Build the Rust release example first; optionally supply a preserved baseline.
No network/model/daemon is involved.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import statistics
import subprocess
import tempfile
import time


def measure(command, env, directory):
    """Sample the child's kernel high-water mark after exec, excluding the launcher.

    wait4/getrusage on a Python-spawned tiny process can include pre-exec parent
    memory. /proc VmHWM belongs to the new executable. It persists between samples,
    but allocations during the final unsampled interval can still be missed.
    """
    executable = Path(shutil.which(command[0]) or command[0]).resolve()
    expected = executable.stat()
    peak, samples = 0, 0
    started = time.perf_counter()
    with (directory / "stdout.json").open("w+") as stdout, (directory / "stderr.txt").open("w+") as stderr:
        process = subprocess.Popen(command, env=env, stdout=stdout, stderr=stderr, start_new_session=True)
        try:
            while process.poll() is None:
                if time.perf_counter() - started > 180:
                    raise TimeoutError("benchmark process exceeded 180 seconds")
                try:
                    actual = Path(f"/proc/{process.pid}/exe").stat()
                    if (actual.st_dev, actual.st_ino) == (expected.st_dev, expected.st_ino):
                        status = Path(f"/proc/{process.pid}/status").read_text()
                        for line in status.splitlines():
                            if line.startswith("VmHWM:"):
                                peak = max(peak, int(line.split()[1]))
                                samples += 1
                except (FileNotFoundError, ProcessLookupError):
                    pass
                time.sleep(0.001)
            wall_ms = (time.perf_counter() - started) * 1000
            if process.returncode:
                raise RuntimeError(f"benchmark {executable.name} exited {process.returncode}; stderr omitted")
        finally:
            if process.poll() is None:
                os.killpg(process.pid, signal.SIGKILL)
                process.wait()
        if not samples or not peak:
            raise RuntimeError("no post-exec VmHWM samples; increase --rounds")
        stdout.seek(0)
        value = json.load(stdout)
    value.update(wall_ms=wall_ms, peak_rss_kib=peak, rss_samples=samples)
    return value

parser = argparse.ArgumentParser()
parser.add_argument("--binary", type=Path, required=True)
parser.add_argument("--baseline-binary", type=Path, help="preserved unmodified Rust benchmark")
parser.add_argument("--baseline-revision", help="Git revision used to build --baseline-binary")
parser.add_argument("--rounds", type=int, default=5000)
parser.add_argument("--output", type=Path, required=True)
args = parser.parse_args()
if args.rounds <= 0:
    parser.error("--rounds must be positive")
if bool(args.baseline_binary) != bool(args.baseline_revision):
    parser.error("--baseline-binary and --baseline-revision must be supplied together")
crate = Path(__file__).resolve().parent.parent
rows = []
with tempfile.TemporaryDirectory(prefix="rp-pi-compare-") as temp:
    env = os.environ.copy()
    env.update(HOME=temp, PI_CODING_AGENT_DIR=str(Path(temp) / ".pi/agent"), PASEO_HOME=str(Path(temp) / ".paseo"), PI_OFFLINE="1")
    commands = [
        ("node", ["node", str(crate / "tools/pi_tool_bench.mjs"), str(args.rounds)]),
        ("rust", [str(args.binary.resolve()), str(args.rounds)]),
    ]
    if args.baseline_binary:
        commands.insert(0, ("baseline", [str(args.baseline_binary.resolve()), str(args.rounds)]))
    for trial in range(1, 4):
        for implementation, command in commands:
            value = measure(command, env, Path(temp))
            value.update(trial=trial, variant=implementation)
            assert value["events"] == args.rounds * 21 * 2
            rows.append(value)
            print(json.dumps(value), flush=True)
summary = {}
for label, _ in commands:
    samples = [r for r in rows if r["variant"] == label]
    summary[label] = {k: statistics.median(r[k] for r in samples) for k in ["wall_ms", "elapsed_ms", "p99_round_ms", "peak_rss_kib"]}
summary["elapsed_speedup_rust_over_node"] = summary["node"]["elapsed_ms"] / summary["rust"]["elapsed_ms"]
summary["wall_speedup_rust_over_node"] = summary["node"]["wall_ms"] / summary["rust"]["wall_ms"]
summary["peak_rss_reduction_pct"] = 100 * (1 - summary["rust"]["peak_rss_kib"] / summary["node"]["peak_rss_kib"])
if args.baseline_binary:
    assert len({r["serialized_bytes"] for r in rows if r["variant"] in ["baseline", "rust"]}) == 1, "Rust wire byte counts changed"
    summary["wall_speedup_rust_over_baseline"] = summary["baseline"]["wall_ms"] / summary["rust"]["wall_ms"]
    summary["elapsed_speedup_rust_over_baseline"] = summary["baseline"]["elapsed_ms"] / summary["rust"]["elapsed_ms"]
    summary["peak_rss_reduction_over_baseline_pct"] = 100 * (1 - summary["rust"]["peak_rss_kib"] / summary["baseline"]["peak_rss_kib"])
metadata = {
    "binary_sha256": hashlib.sha256(args.binary.read_bytes()).hexdigest(),
    "input_sha256": hashlib.sha256((crate / "tests/fixtures/protocol_vectors.json").read_bytes()).hexdigest(),
    "provider_source_sha256": hashlib.sha256((crate / "src/protocol.rs").read_bytes()).hexdigest(),
    "architecture": os.uname().machine,
    "rounds_per_process": args.rounds,
    "process_order": " then ".join(label for label, _ in commands) + ", repeated 3 times serially",
}
if args.baseline_binary:
    metadata.update(
        baseline_binary_sha256=hashlib.sha256(args.baseline_binary.read_bytes()).hexdigest(),
        baseline_revision=args.baseline_revision,
    )
report = {"scope": "offline Pi tool helper replay only; pre-parsed shared corpus, 21 lifecycles/round, mapping+serialization with the checks performed by each adapter; optimized Rust constructs typed events directly; optional baseline is the preserved original Rust binary; excludes image materialization/spawn/model/daemon/relay; 3 serial runs each, process RSS includes runtime and modules; JSON number spellings may differ", "measurement": {"wall": "parent perf_counter, process spawn through exit", "rss": "Linux post-exec /proc/<pid>/status VmHWM sampled every 1ms; final unsampled interval may be missed; excludes launcher RSS"}, "metadata": metadata, "samples": rows, "median": summary}
args.output.parent.mkdir(parents=True, exist_ok=True)
args.output.write_text(json.dumps(report, indent=2) + "\n")
print(json.dumps(summary), flush=True)
