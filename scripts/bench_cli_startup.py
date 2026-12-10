#!/usr/bin/env python3
"""Sequential CLI startup benchmark with isolated HOME and no daemon requests.

python3 scripts/bench_cli_startup.py --binary /path/to/release/rust-paseo \
    --original-cli /path/to/@getpaseo/cli/bin/paseo --iterations 50 \
    --output /tmp/cli-startup.json

This measures process creation + help/version + process exit. It does not measure
request latency, provider execution, steady-state daemon RSS, or an end-to-end
speedup. Use a release binary for performance acceptance after dependencies land.
"""
from __future__ import annotations

import argparse
import json
import math
import os
from pathlib import Path
import shutil
import statistics
import subprocess
import tempfile
import time


def measure(command: list[str], env: dict[str, str], cwd: str, iterations: int) -> dict:
    def invoke() -> float:
        started = time.perf_counter_ns()
        result = subprocess.run(
            command, env=env, cwd=cwd, stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=15, check=False,
        )
        elapsed = (time.perf_counter_ns() - started) / 1_000_000
        if result.returncode or not result.stdout:
            # Do not copy third-party diagnostics/environment into benchmark evidence.
            raise RuntimeError(f"Benchmark invocation failed (exit={result.returncode})")
        return elapsed

    for _ in range(3):
        invoke()
    samples = [invoke() for _ in range(iterations)]
    ordered = sorted(samples)

    def percentile(percent: int) -> float:
        return ordered[max(0, math.ceil(percent / 100 * len(ordered)) - 1)]

    return {
        "samples": iterations,
        "p50_ms": round(percentile(50), 3),
        "p95_ms": round(percentile(95), 3),
        "p99_ms": round(percentile(99), 3),
        "min_ms": round(min(samples), 3),
        "max_ms": round(max(samples), 3),
        "mean_ms": round(statistics.mean(samples), 3),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--original-cli", type=Path)
    parser.add_argument("--iterations", type=int, default=50)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if not 1 <= args.iterations <= 1000:
        parser.error("--iterations must be between 1 and 1000")
    binary = args.binary.resolve(strict=True)
    commands = {"rust": [str(binary)]}
    if args.original_cli:
        node = shutil.which("node")
        if node is None:
            parser.error("Node is required only for --original-cli")
        commands["original"] = [node, str(args.original_cli.resolve(strict=True))]

    report = {
        "scope": "process startup + offline help/version + exit; no daemon request",
        "percentile": "nearest rank",
        "warmup_per_scenario": 3,
        "samples_are_sequential": True,
        "build_profile": "caller-supplied; use release for acceptance",
        "results": {},
    }
    with tempfile.TemporaryDirectory(prefix="rust-paseo-cli-startup-") as tmp:
        home = Path(tmp) / "paseo-home"
        home.mkdir(mode=0o700)
        env = {key: os.environ[key] for key in ("PATH", "LANG", "LC_ALL", "LD_LIBRARY_PATH") if key in os.environ}
        env.update({
            "HOME": tmp,
            "XDG_CONFIG_HOME": str(Path(tmp) / "xdg"),
            "PASEO_HOME": str(home),
            "NO_COLOR": "1",
        })
        for name, command in commands.items():
            report["results"][name] = {
                scenario: measure([*command, "--home", str(home), flag], env, tmp, args.iterations)
                for scenario, flag in (("version", "--version"), ("help", "--help"))
            }
    text = json.dumps(report, ensure_ascii=False, indent=2) + "\n"
    if args.output:
        args.output.write_text(text, encoding="utf-8")
    print(text, end="")


if __name__ == "__main__":
    main()
