#!/usr/bin/env python3
"""Three serial, isolated processes per implementation; GNU time reports process peak RSS.
Build the Rust release example first. No network/model/daemon is involved.
"""
import argparse
import json
import os
from pathlib import Path
import statistics
import subprocess
import tempfile

parser = argparse.ArgumentParser()
parser.add_argument("--binary", type=Path, required=True)
parser.add_argument("--rounds", type=int, default=5000)
parser.add_argument("--output", type=Path, required=True)
args = parser.parse_args()
crate = Path(__file__).resolve().parent.parent
rows = []
with tempfile.TemporaryDirectory(prefix="rp-pi-compare-") as temp:
    env = os.environ.copy()
    env.update(HOME=temp, PI_CODING_AGENT_DIR=str(Path(temp) / ".pi/agent"), PASEO_HOME=str(Path(temp) / ".paseo"), PI_OFFLINE="1")
    for trial in range(1, 4):
        for implementation, command in [
            ("node", ["node", str(crate / "tools/pi_tool_bench.mjs"), str(args.rounds)]),
            ("rust", [str(args.binary.resolve()), str(args.rounds)]),
        ]:
            stats = Path(temp) / "time.txt"
            completed = subprocess.run(["/usr/bin/time", "-f", "%e %M", "-o", str(stats), *command],
                                       env=env, text=True, capture_output=True, check=True)
            value = json.loads(completed.stdout)
            wall, rss = stats.read_text().split()
            value.update(trial=trial, wall_ms=float(wall) * 1000, peak_rss_kib=int(rss))
            assert value["events"] == args.rounds * 21 * 2
            rows.append(value)
            print(json.dumps(value), flush=True)
summary = {}
for label in ["node", "rust"]:
    samples = [r for r in rows if r["implementation"].startswith(label)]
    summary[label] = {k: statistics.median(r[k] for r in samples) for k in ["wall_ms", "elapsed_ms", "p99_round_ms", "peak_rss_kib"]}
summary["elapsed_speedup_rust_over_node"] = summary["node"]["elapsed_ms"] / summary["rust"]["elapsed_ms"]
summary["peak_rss_reduction_pct"] = 100 * (1 - summary["rust"]["peak_rss_kib"] / summary["node"]["peak_rss_kib"])
report = {"scope": "offline Pi tool helper replay only; pre-parsed shared corpus, 21 lifecycles/round, mapping+serialization; Rust schema validation vs upstream argument/result Zod validation; excludes image materialization/spawn/model/daemon/relay; 3 serial runs each, process RSS includes runtime and modules; JSON number spellings may differ", "samples": rows, "median": summary}
args.output.parent.mkdir(parents=True, exist_ok=True)
args.output.write_text(json.dumps(report, indent=2) + "\n")
print(json.dumps(summary), flush=True)
