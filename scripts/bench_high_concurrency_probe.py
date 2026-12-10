#!/usr/bin/env python3
"""W4.2 small real WS/CLI contract probe, never performance acceptance.

PRD: docs/prd/rp-4b-high-concurrency-bench.md §9. Uses owned temporary homes,
random loopback listeners, idle agents and direct plugin timeline appends.
It does not execute model calls or simulate active Provider streaming.
"""

import argparse
import asyncio
import json
from pathlib import Path
import signal
import sys

from benchlib.real import ProbeTarget, run_probe


async def execute(backend):
    loop = asyncio.get_running_loop()
    task = asyncio.current_task()
    loop.add_signal_handler(signal.SIGTERM, task.cancel)
    results = []
    backends = ("node", "rust") if backend == "compare" else (backend,)
    try:
        for kind in backends:
            results.append(await run_probe(ProbeTarget(kind)))
        return results
    finally:
        loop.remove_signal_handler(signal.SIGTERM)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--backend", choices=("rust", "node", "compare"), default="compare")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    report = {
        "schema_version": 1, "backend": args.backend,
        "measurement_kind": "paseo_adapter_probe",
        "acceptance": {"eligible": False, "passed": False,
                       "reasons": ["contract_probe_only", "dependencies_not_ready",
                                   "no_active_mock_provider_streams", "no_sustained_load"]},
        "perf_gain": None, "mem_reduction": None,
        "metrics_note": "Idle agents and direct plugin timeline appends only; no model calls, "
                        "no latency/CPU/RSS comparison or formal benchmark acceptance.",
    }
    code = 0
    try:
        report["results"] = asyncio.run(execute(args.backend))
        report["passed"] = all(item["passed"] for item in report["results"])
    except (KeyboardInterrupt, asyncio.CancelledError):
        report.update(passed=False, error="interrupted")
        code = 130
    except (RuntimeError, OSError, ValueError, EOFError, TypeError, KeyError, asyncio.TimeoutError):
        # Fixed code only: third-party diagnostics may contain socket frames or paths.
        report.update(passed=False, error="adapter_probe_failed")
        code = 1
    text = json.dumps(report, indent=2, allow_nan=False) + "\n"
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(text)
    print(text, end="")
    return code


if __name__ == "__main__":
    sys.exit(main())
