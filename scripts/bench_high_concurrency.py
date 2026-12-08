#!/usr/bin/env python3
"""W4.2 load-generator prototype. Default runs an isolated offline fixture.

A passing --quick checks the harness only. Real Rust/Node adapters are deliberately
unavailable until W3 daemon/CLI/lifecycle prerequisites are integrated. See PRD:
docs/prd/rp-4b-high-concurrency-bench.md.
"""

import argparse
import asyncio
from dataclasses import replace
import json
from pathlib import Path
import signal
import sys

from benchlib.load import run_benchmark
from benchlib.model import BenchConfig
from benchlib.target import FixtureTarget


def parser():
    result = argparse.ArgumentParser(description=__doc__)
    result.add_argument("--quick", action="store_true", help="2s, full concurrency, fixture self-test only")
    result.add_argument("--backend", choices=("fixture", "rust", "node", "compare"), default="fixture")
    result.add_argument("--duration", type=float, help="measurement seconds; default 300, quick 2")
    result.add_argument("--output", type=Path, help="also save the complete JSON report")
    return result


async def execute(config):
    task = asyncio.current_task()
    loop = asyncio.get_running_loop()
    loop.add_signal_handler(signal.SIGTERM, task.cancel)
    try:
        return await run_benchmark(FixtureTarget(), config)
    finally:
        loop.remove_signal_handler(signal.SIGTERM)


def main():
    args = parser().parse_args()
    if args.backend != "fixture":
        print(json.dumps({
            "schema_version": 1, "backend": args.backend, "error": "dependencies_not_ready",
            "required": ["rp-3a-daemon-ws-core", "rp-3c-rust-cli", "rp-3d-daemon-lifecycle-supervisor"],
            "metrics_note": "Real WS/CLI adapters pending; no fixture fallback or performance claim.",
        }))
        return 2
    try:
        config = BenchConfig.quick() if args.quick else BenchConfig()
        if args.duration is not None:
            config = replace(config, duration=args.duration)
        report = asyncio.run(execute(config))
    except (KeyboardInterrupt, asyncio.CancelledError):
        print(json.dumps({"schema_version": 1, "error": "interrupted"}))
        return 130
    except (RuntimeError, OSError, ValueError, asyncio.TimeoutError):
        print(json.dumps({"schema_version": 1, "error": "benchmark_failed"}))
        return 1
    text = json.dumps(report, indent=2, allow_nan=False)
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(text + "\n")
    print(text)
    return 0 if report["self_test_passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
