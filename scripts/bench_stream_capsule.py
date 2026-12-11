#!/usr/bin/env python3
"""Paired release C2 benchmark; records old/fast/legacy/mixed costs explicitly."""
import argparse
import json
import os
from pathlib import Path
import statistics
import subprocess
import time

SLOT = Path("/home/ubuntu/ws/project/rust-paseo/target/experiments/pi-parallel-dev/live/swarm-target/rp-4b-high-concurrency-bench__slot_C")
ROOT = Path(__file__).resolve().parent.parent


def chain_benchmark(args):
    rows = []
    for readers in (0, 1, 5, 50):
        for pair in range(args.pairs):
            modes = ("old", "capsule") if pair % 2 == 0 else ("capsule", "old")
            for mode in modes:
                binary = args.chain_before if mode == "old" else args.chain_after
                row = json.loads(subprocess.check_output([str(binary), str(readers), str(args.events)], text=True, timeout=90))
                row.update(mode=mode, pair=pair)
                rows.append(row)
    summaries = []
    for readers in (0, 1, 5, 50):
        result = {"readers": readers}
        for mode in ("old", "capsule"):
            selected = [row for row in rows if row["mode"] == mode and row["readers"] == readers]
            result[mode] = {key: statistics.median(row[key] for row in selected) for key in ("wall_ms", "cpu_ms", "vmhwm_kib", "publish_p99_us", "control_p99_us", "delivery_p99_us", "writer_rejections")}
            result[mode]["wall_range_ms"] = [min(row["wall_ms"] for row in selected), max(row["wall_ms"] for row in selected)]
        for key, metric in (("wall_improvement_pct", "wall_ms"), ("rss_improvement_pct", "vmhwm_kib")):
            result[key] = 100 * (1 - result["capsule"][metric] / result["old"][metric])
        summaries.append(result)
    five = summaries[2]
    report = {"scope": "actual Local socket + durable writer; baseline source 0b86c79f; plugin fixture", "pairs": args.pairs, "events": args.events,
              "success": five["wall_improvement_pct"] >= 10 and five["rss_improvement_pct"] >= 5,
              "summary": summaries, "samples": rows, "pending": ["real provider and formal workload", "paired relay performance", "latency noise acceptance gate"]}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps({key: report[key] for key in ("success", "summary")}, indent=2))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events", type=int, default=1200)
    parser.add_argument("--pairs", type=int, default=3)
    parser.add_argument("--output", type=Path, default=ROOT / "target/battle-c/pipeline.json")
    parser.add_argument("--skip-build", action="store_true")
    parser.add_argument("--chain-before", type=Path)
    parser.add_argument("--chain-after", type=Path)
    args = parser.parse_args()
    if args.chain_before or args.chain_after:
        if not (args.chain_before and args.chain_after):
            parser.error("both chain binaries are required")
        chain_benchmark(args)
        return
    env = dict(os.environ, CARGO_TARGET_DIR=str(SLOT), CARGO_INCREMENTAL="0")
    if not args.skip_build:
        subprocess.run(["cargo", "build", "--release", "-j", "2", "-p", "paseo-daemon", "--example", "stream_capsule_bench"], cwd=ROOT, env=env, check=True)
    binary = SLOT / "release/examples/stream_capsule_bench"
    rows = []
    for readers in (0, 1, 5, 50):
        for pair in range(args.pairs):
            # Alternate order to expose scheduling/temperature bias.
            modes = ("old", "capsule") if pair % 2 == 0 else ("capsule", "old")
            for mode in modes:
                row = json.loads(subprocess.check_output([str(binary), mode, str(readers), str(args.events)], env=env, text=True, timeout=90))
                row["pair"] = pair
                rows.append(row)
        for mode in ("legacy", "mixed"):
            rows.append(json.loads(subprocess.check_output([str(binary), mode, str(readers), str(args.events)], env=env, text=True, timeout=90)))
    summaries = []
    for readers in (0, 1, 5, 50):
        selected = [row for row in rows if row["readers"] == readers]
        summary = {"readers": readers}
        for mode in ("old", "capsule", "legacy", "mixed"):
            samples = [row for row in selected if row["mode"] == mode]
            summary[mode] = {key: statistics.median(row[key] for row in samples) for key in (
                "wall_ms", "cpu_ms", "vmhwm_kib", "publish_p99_us", "control_p99_us", "delivery_p99_us",
                "common_encodes", "peak_unique_pages", "peak_page_capacity_bytes")}
        summary["wall_improvement_pct"] = 100 * (1 - summary["capsule"]["wall_ms"] / summary["old"]["wall_ms"])
        summary["rss_improvement_pct"] = 100 * (1 - summary["capsule"]["vmhwm_kib"] / summary["old"]["vmhwm_kib"])
        summary["old_wall_range_ms"] = [min(row["wall_ms"] for row in selected if row["mode"] == "old"), max(row["wall_ms"] for row in selected if row["mode"] == "old")]
        summary["capsule_wall_range_ms"] = [min(row["wall_ms"] for row in selected if row["mode"] == "capsule"), max(row["wall_ms"] for row in selected if row["mode"] == "capsule")]
        summaries.append(summary)
    five = summaries[2]
    checksums_match = all(len({row["checksum"] for row in rows if row["readers"] == readers}) == 1 for readers in (0, 1, 5, 50))
    report = {"scope": "fixed-input bounded FIFO expressions in release, batch=32; separate from real-chain regression and provider workloads", "events": args.events, "pairs": args.pairs,
        "success": checksums_match and five["wall_improvement_pct"] >= 10 and five["rss_improvement_pct"] >= 5,
        "checksums_match": checksums_match, "summary": summaries, "samples": rows,
        "pending": ["real provider and formal workload", "real socket before/after latency and RSS"]}
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps({"success": report["success"], "summary": summaries, "output": str(args.output)}, indent=2))


if __name__ == "__main__":
    main()
