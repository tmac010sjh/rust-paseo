#!/usr/bin/env python3
"""Serial isolated round-16 gates; retain local logs and publish only sanitized summaries."""
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import time

root = Path(__file__).resolve().parent.parent
env = os.environ.copy()
env.update(CARGO_INCREMENTAL="0", CARGO_TARGET_DIR="/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3h-latest-v021-compat", RUST_TEST_THREADS="1")
steps = [
    ("workspace", ["cargo", "test", "--locked", "--workspace", "-j", "1"]),
    ("clippy", ["cargo", "clippy", "--locked", "--workspace", "--all-targets", "-j", "1", "--", "-D", "warnings"]),
    ("fmt", ["cargo", "fmt", "--all", "--", "--check"]),
    ("build", ["cargo", "build", "--locked", "-p", "paseo-daemon", "-p", "paseo-cli", "-j", "1"]),
    *[(name + "-oracle", ["node", "scripts/rp-3h-switch-" + name + "-oracle.mjs", "--check"]) for name in ["handoff", "lifecycle", "retry", "legacy"]],
    *[(name + "-sdk", ["node", "scripts/rp-3h-" + name + "-e2e.mjs"]) for name in ["switch", "directory", "queue", "owned", "clients"]],
    ("password-sdk", ["node", "scripts/rp-3h-password-e2e.mjs", "--sdk"]),
]
result = {"revision": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True).strip(), "tracked_diff_sha256": hashlib.sha256(subprocess.check_output(["git", "diff", "HEAD"], cwd=root)).hexdigest(), "steps": [], "running": True}
status = Path("/tmp/rp-3h-round16-status.json")
for name, command in steps:
    result["current"] = name
    status.write_text(json.dumps(result, indent=2) + "\n")
    log = Path(f"/tmp/rp-3h-round16-final-{name}.log")
    started = time.monotonic()
    with log.open("wb") as output:
        try:
            code = subprocess.run(command, cwd=root, env=env, stdout=output, stderr=subprocess.STDOUT, timeout=1200).returncode
        except subprocess.TimeoutExpired:
            code = 124
    data = log.read_bytes()
    step = {"name": name, "passed": code == 0, "exit_code": code, "elapsed_seconds": round(time.monotonic() - started, 3), "log_sha256": hashlib.sha256(data).hexdigest()}
    if name == "workspace":
        matches = re.findall(rb"test result: (\w+)\. (\d+) passed; (\d+) failed; (\d+) ignored", data)
        step.update(suites=len(matches), passed_tests=sum(int(m[1]) for m in matches), failed_tests=sum(int(m[2]) for m in matches), ignored=sum(int(m[3]) for m in matches))
    if name.endswith(("sdk", "oracle")):
        try:
            step["result"] = json.loads(data.decode().splitlines()[-1])
        except (ValueError, IndexError):
            pass
    result["steps"].append(step)
    if code:
        result["running"] = False
        result["failed"] = name
        break
else:
    result["running"] = False
    result["passed"] = True
status.write_text(json.dumps(result, indent=2) + "\n")
