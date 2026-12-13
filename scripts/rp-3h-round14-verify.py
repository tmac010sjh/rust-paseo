#!/usr/bin/env python3
"""Serial rp-3h gates; logs stay local, only sanitized summaries may be committed."""
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess

root = Path(__file__).resolve().parent.parent
env = os.environ.copy()
env.update(CARGO_INCREMENTAL="0", CARGO_TARGET_DIR="/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3h-latest-v021-compat", RUST_TEST_THREADS="1")
steps = [
    ("workspace", ["cargo", "test", "--locked", "--workspace", "-j", "1"]),
    ("clippy", ["cargo", "clippy", "--locked", "--workspace", "--all-targets", "-j", "1", "--", "-D", "warnings"]),
    ("fmt", ["cargo", "fmt", "--all", "--", "--check"]),
    ("build", ["cargo", "build", "--locked", "-p", "paseo-daemon", "-p", "paseo-cli", "-j", "1"]),
    ("handoff-oracle", ["node", "scripts/rp-3h-switch-handoff-oracle.mjs", "--check"]),
    ("lifecycle-oracle", ["node", "scripts/rp-3h-switch-lifecycle-oracle.mjs", "--check"]),
    ("retry-oracle", ["node", "scripts/rp-3h-switch-retry-oracle.mjs", "--check"]),
    ("directory-sdk", ["node", "scripts/rp-3h-directory-e2e.mjs"]),
    ("queue-sdk", ["node", "scripts/rp-3h-queue-e2e.mjs"]),
    ("owned-sdk", ["node", "scripts/rp-3h-owned-e2e.mjs"]),
    ("clients-sdk", ["node", "scripts/rp-3h-clients-e2e.mjs"]),
    ("password-sdk", ["node", "scripts/rp-3h-password-e2e.mjs", "--sdk"]),
]
result = {"revision": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True).strip(), "steps": [], "running": True}
status = Path("/tmp/rp-3h-round14-status.json")
for name, cmd in steps:
    result["current"] = name
    status.write_text(json.dumps(result, indent=2) + "\n")
    log = Path(f"/tmp/rp-3h-round14-final-{name}.log")
    with log.open("wb") as output:
        code = subprocess.run(cmd, cwd=root, env=env, stdout=output, stderr=subprocess.STDOUT).returncode
    data = log.read_bytes()
    step = {"name": name, "passed": code == 0, "exit_code": code, "log_sha256": hashlib.sha256(data).hexdigest()}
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
