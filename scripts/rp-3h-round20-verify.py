#!/usr/bin/env python3
"""Serial, fixed-revision gates for round20 rewind recovery foundations."""
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import time

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "target/rp-3h-round20/gates"
OUT.mkdir(parents=True, exist_ok=True)
env = os.environ.copy()
env.update(CARGO_INCREMENTAL="0", CARGO_TARGET_DIR="/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3h-latest-v021-compat", RUST_TEST_THREADS="1")
steps = [
    ("workspace", ["cargo", "test", "--locked", "--workspace", "-j", "1"]),
    ("clippy", ["cargo", "clippy", "--locked", "--workspace", "--all-targets", "-j", "1", "--", "-D", "warnings"]),
    ("fmt", ["cargo", "fmt", "--all", "--", "--check"]),
    ("build", ["cargo", "build", "--locked", "-p", "paseo-daemon", "-p", "paseo-cli", "-j", "1"]),
    *[(name + "-oracle", ["node", "scripts/rp-3h-" + name + "-oracle.mjs", "--check"]) for name in ["rewind", "attention", "discovery", "workspace-activity", "behavior", "switch-handoff", "switch-lifecycle", "switch-retry", "switch-legacy", "switch-intent"]],
    *[(name + "-sdk", ["node", "scripts/rp-3h-" + name + "-e2e.mjs"]) for name in ["attention", "discovery", "directory", "switch", "queue", "owned", "clients"]],
    ("password-sdk", ["node", "scripts/rp-3h-password-e2e.mjs", "--sdk"]),
]

def revision():
    return subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()

def diff_hash():
    return hashlib.sha256(subprocess.check_output(["git", "diff", "HEAD"], cwd=ROOT)).hexdigest()

result = {
    "schema_version": 1,
    "reference_prd": "docs/prd/rp-3h-latest-v021-compat.md §34",
    "scope": "round20 durable rewind cut/recovery foundations; actual rewind/retirement and discoveryQuery gates remain incomplete",
    "revision": revision(),
    "tracked_diff_sha256": diff_hash(),
    "network": "random loopback only",
    "external_models": False,
    "production_access": False,
    "steps": [],
    "running": True,
}
status = OUT / "status.json"
for name, command in steps:
    result["current"] = name
    status.write_text(json.dumps(result, indent=2) + "\n")
    log = OUT / f"{name}.log"
    started = time.monotonic()
    with log.open("wb") as output:
        try:
            code = subprocess.run(command, cwd=ROOT, env=env, stdout=output, stderr=subprocess.STDOUT, timeout=1200).returncode
        except subprocess.TimeoutExpired:
            code = 124
    data = log.read_bytes()
    step = {"name": name, "passed": code == 0, "exit_code": code, "elapsed_seconds": round(time.monotonic() - started, 3), "log_sha256": hashlib.sha256(data).hexdigest()}
    if name == "workspace":
        matches = re.findall(rb"test result: (\w+)\. (\d+) passed; (\d+) failed; (\d+) ignored", data)
        step.update(suites=len(matches), passed_tests=sum(int(m[1]) for m in matches), failed_tests=sum(int(m[2]) for m in matches), ignored=sum(int(m[3]) for m in matches))
    result["steps"].append(step)
    if code:
        result.update(running=False, passed=False, failed=name)
        break
else:
    result.update(running=False, passed=True)
result["source_unchanged"] = revision() == result["revision"] and diff_hash() == result["tracked_diff_sha256"]
if not result["source_unchanged"]:
    result.update(passed=False, failed="source_changed_during_gates")
status.write_text(json.dumps(result, indent=2) + "\n")
print(json.dumps({"passed": result["passed"], "steps": len(result["steps"]), "failed": result.get("failed"), "source_unchanged": result["source_unchanged"]}))
