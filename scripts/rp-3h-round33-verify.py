#!/usr/bin/env python3
"""Fixed-SHA serial compaction stage gates, compatibility PRD §49."""
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import time

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "target/rp-3h-round33/stage"
ENV = dict(os.environ, CARGO_INCREMENTAL="0", CARGO_TARGET_DIR="/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3h-latest-v021-compat", RUST_TEST_THREADS="1")
STEPS = [
    ("providers", ["cargo", "test", "--offline", "--locked", "-p", "paseo-providers", "--all-targets", "-j", "2"]),
    ("clippy", ["cargo", "clippy", "--offline", "--locked", "--workspace", "--all-targets", "-j", "2", "--", "-D", "warnings"]),
    ("fmt", ["cargo", "fmt", "--all", "--", "--check"]),
    ("claude-probe-build", ["cargo", "build", "--offline", "--locked", "-p", "paseo-providers", "--example", "claude_rewind_probe", "-j", "2"]),
    ("claude-compaction-native", ["node", "scripts/rp-3h-claude-query-e2e.mjs", "--compaction", "--repeat-rewind"]),
    ("claude-metadata-native", ["node", "scripts/rp-3h-claude-query-e2e.mjs", "--metadata", "--repeat-rewind"]),
    ("claude-chain-native", ["node", "scripts/rp-3h-claude-query-e2e.mjs", "--repeat-rewind"]),
    ("claude-initialize-native", ["node", "scripts/rp-3h-claude-native-e2e.mjs"]),
    *[(name + "-oracle", ["node", "scripts/rp-3h-" + name + "-oracle.mjs", "--check"]) for name in ["claude-history", "claude-fork", "claude-rewind"]],
]


def revision():
    return subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()


def clean():
    return not subprocess.check_output(["git", "status", "--porcelain"], cwd=ROOT).strip()


active = None
result = {}


def save():
    (OUT / "status.json").write_text(json.dumps(result, indent=2) + "\n")


def stop_active():
    if active is not None and active.poll() is None:
        os.killpg(active.pid, signal.SIGTERM)
        try:
            active.wait(timeout=5)
        except subprocess.TimeoutExpired:
            os.killpg(active.pid, signal.SIGKILL)
            active.wait()


def interrupted(signum, _frame):
    stop_active()
    result.update(running=False, passed=False, failed="interrupted", signal=signum)
    save()
    raise SystemExit(128 + signum)


if __name__ == "__main__":
    OUT.mkdir(parents=True, exist_ok=True)
    lease = (OUT / "verify.lock").open("w")
    fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
    if not clean():
        raise SystemExit("Fixed-revision stage gates require committed sources")
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, interrupted)
    result.update(schema_version=1, reference_prd="docs/prd/rp-3h-latest-v021-compat.md §49", scope="Provider compaction stage: bounded branch pruning and native fragments, complete SDK files/replay/IDs and actual CLI consecutive rewinds; fold/target aliases/Daemon/public rewind remain incomplete", revision=revision(), network="random loopback only; offline peers use stdio", external_models=False, production_access=False, steps=[], running=True)
    for name, command in STEPS:
        if revision() != result["revision"] or not clean():
            result.update(running=False, passed=False, failed="source_changed_during_gates")
            break
        result.update(current=name, current_elapsed_seconds=0)
        save()
        log = OUT / f"{name}.log"
        started = time.monotonic()
        print(json.dumps({"started": name}), flush=True)
        with log.open("wb") as output:
            active = subprocess.Popen(command, cwd=ROOT, env=ENV, stdout=output, stderr=subprocess.STDOUT, start_new_session=True)
            while True:
                try:
                    code = active.wait(timeout=20)
                    break
                except subprocess.TimeoutExpired:
                    result["current_elapsed_seconds"] = round(time.monotonic() - started, 1)
                    save()
                    print(json.dumps({"running": name, "elapsed_seconds": result["current_elapsed_seconds"]}), flush=True)
                    if result["current_elapsed_seconds"] >= 120:
                        stop_active()
                        code = 124
                        break
        active = None
        data = log.read_bytes()
        step = dict(name=name, command=command, passed=code == 0, exit_code=code, elapsed_seconds=round(time.monotonic() - started, 3), log_sha256=hashlib.sha256(data).hexdigest())
        if name == "providers":
            matches = re.findall(rb"test result: (\w+)\. (\d+) passed; (\d+) failed; (\d+) ignored", data)
            step.update(suites=len(matches), passed_tests=sum(int(m[1]) for m in matches), failed_tests=sum(int(m[2]) for m in matches), ignored=sum(int(m[3]) for m in matches))
            step["passed"] = step["passed"] and bool(matches) and step["passed_tests"] > 0 and step["failed_tests"] == 0
        result["steps"].append(step)
        save()
        print(json.dumps({"completed": name, "passed": step["passed"], "elapsed_seconds": step["elapsed_seconds"]}), flush=True)
        if not step["passed"]:
            result.update(running=False, passed=False, failed=name)
            break
    else:
        result.update(running=False, passed=True)
    result["source_unchanged"] = revision() == result["revision"] and clean()
    if not result["source_unchanged"]:
        result.update(passed=False, failed="source_changed_during_gates")
    save()
    print(json.dumps({"passed": result["passed"], "steps": len(result["steps"]), "failed": result.get("failed"), "source_unchanged": result["source_unchanged"]}), flush=True)
    raise SystemExit(0 if result["passed"] else 1)
