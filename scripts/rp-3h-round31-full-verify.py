#!/usr/bin/env python3
"""Serial fixed-SHA gates for PRD §48. Logs contain no native request bodies."""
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
OUT = ROOT / "target/rp-3h-round31/gates"
OUT.mkdir(parents=True, exist_ok=True)
ENV = os.environ.copy()
ENV.update(CARGO_INCREMENTAL="0", CARGO_TARGET_DIR="/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3h-latest-v021-compat", RUST_TEST_THREADS="1")
ORACLES = ["claude-history", "claude-fork", "claude-rewind", "codex-history", "codex-rewind", "content", "payload", "retirement", "rewind", "attention", "discovery", "workspace-activity", "behavior", "switch-handoff", "switch-lifecycle", "switch-retry", "switch-legacy", "switch-intent", "directory", "queue", "switch-queue", "switch-timeline", "password", "agent-config", "admission-v021", "cli-help"]
STEPS = [
    ("workspace", ["cargo", "test", "--offline", "--locked", "--workspace", "-j", "1"]),
    ("clippy", ["cargo", "clippy", "--offline", "--locked", "--workspace", "--all-targets", "-j", "1", "--", "-D", "warnings"]),
    ("fmt", ["cargo", "fmt", "--all", "--", "--check"]),
    ("build", ["cargo", "build", "--offline", "--locked", "-p", "paseo-daemon", "-p", "paseo-cli", "-j", "1"]),
    ("claude-probe-build", ["cargo", "build", "--offline", "--locked", "-p", "paseo-providers", "--example", "claude_rewind_probe", "-j", "1"]),
    ("claude-metadata-native", ["node", "scripts/rp-3h-claude-query-e2e.mjs", "--metadata", "--repeat-rewind"]),
    ("claude-chain-native", ["node", "scripts/rp-3h-claude-query-e2e.mjs", "--repeat-rewind"]),
    ("claude-query-native", ["node", "scripts/rp-3h-claude-query-e2e.mjs"]),
    ("claude-initialize-native", ["node", "scripts/rp-3h-claude-native-e2e.mjs"]),
    ("inventory", ["node", "scripts/rp-3h-upstream-inventory.mjs", "--check"]),
    *[(name + "-oracle", ["node", "scripts/rp-3h-" + name + "-oracle.mjs", "--check"]) for name in ORACLES],
    *[(name + "-sdk", ["node", "scripts/rp-3h-" + name + "-e2e.mjs"]) for name in ["content", "attention", "discovery", "directory", "switch", "queue", "owned", "clients"]],
    ("password-sdk", ["node", "scripts/rp-3h-password-e2e.mjs", "--sdk"]),
]


def revision():
    return subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()


def clean():
    return not subprocess.check_output(["git", "status", "--porcelain"], cwd=ROOT).strip()


active = None
result = {}
status = OUT / "status.json"


def stop_active():
    if active is not None and active.poll() is None:
        os.killpg(active.pid, signal.SIGTERM)
        try:
            active.wait(timeout=10)
        except subprocess.TimeoutExpired:
            os.killpg(active.pid, signal.SIGKILL)
            active.wait()


def save():
    status.write_text(json.dumps(result, indent=2) + "\n")


def interrupted(signum, _frame):
    stop_active()
    result.update(running=False, passed=False, failed="interrupted", signal=signum)
    save()
    raise SystemExit(128 + signum)


if __name__ == "__main__":
    lease = (OUT / "verify.lock").open("w")
    fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
    if not clean():
        raise SystemExit("Fixed-revision gates require a clean committed source tree")
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, interrupted)
    result.update(schema_version=1, reference_prd="docs/prd/rp-3h-latest-v021-compat.md §48", scope="Claude session metadata/data-flow/lineage inheritance, bounded replay IDs, SDK complete-file/replay differential, actual CLI metadata and basic consecutive rewinds; compaction/fold and public rewind remain closed", revision=revision(), network="random loopback only; native peers use stdio", external_models=False, production_access=False, steps=[], running=True)
    for name, command in STEPS:
        result.update(current=name, current_elapsed_seconds=0)
        save()
        log = OUT / f"{name}.log"
        started = time.monotonic()
        print(json.dumps({"started": name}), flush=True)
        with log.open("wb") as output:
            active = subprocess.Popen(command, cwd=ROOT, env=ENV, stdout=output, stderr=subprocess.STDOUT, start_new_session=True)
            while True:
                try:
                    code = active.wait(timeout=30)
                    break
                except subprocess.TimeoutExpired:
                    result["current_elapsed_seconds"] = round(time.monotonic() - started, 1)
                    save()
                    print(json.dumps({"running": name, "elapsed_seconds": result["current_elapsed_seconds"]}), flush=True)
                    if result["current_elapsed_seconds"] > 1800:
                        stop_active()
                        code = 124
                        break
        active = None
        data = log.read_bytes()
        step = {"name": name, "command": command, "passed": code == 0, "exit_code": code, "elapsed_seconds": round(time.monotonic() - started, 3), "log_sha256": hashlib.sha256(data).hexdigest()}
        if name == "workspace":
            matches = re.findall(rb"test result: (\w+)\. (\d+) passed; (\d+) failed; (\d+) ignored", data)
            step.update(suites=len(matches), passed_tests=sum(int(m[1]) for m in matches), failed_tests=sum(int(m[2]) for m in matches), ignored=sum(int(m[3]) for m in matches))
            step["passed"] = step["passed"] and bool(matches) and step["passed_tests"] > 0 and step["failed_tests"] == 0
        result["steps"].append(step)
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
