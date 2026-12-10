#!/usr/bin/env python3
"""rp-3f reproducible offline gates. Raw logs stay in this worktree's ignored target.

Run after committing implementation. The JSON contains no logs/credentials and
records the exact source commit, command, elapsed time and Rust test totals.
These timings are gate durations, not performance/RSS measurements.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import time

ROOT = Path(__file__).resolve().parents[1]
TARGET = "/home/ubuntu/ws/project/rust-paseo/target/wt-rp-3f-pr-worktree-checkout"
ORACLE_REPORT = "crates/paseo-daemon/tests/evidence/rp-3f-node-oracle.json"


def git(*args):
    return subprocess.check_output(["git", *args], cwd=ROOT, text=True).strip()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", type=Path, default=ROOT / "crates/paseo-daemon/tests/evidence/rp-3f-validation.json")
    args = parser.parse_args()
    logs = ROOT / "target/rp-3f-verification"
    logs.mkdir(parents=True, exist_ok=True)
    env = dict(os.environ, CARGO_INCREMENTAL="0", CARGO_TARGET_DIR=TARGET, RUST_TEST_THREADS="1")
    source = git("rev-parse", "HEAD")
    allowed_changes = {ORACLE_REPORT}
    if args.report.resolve().is_relative_to(ROOT):
        allowed_changes.add(str(args.report.resolve().relative_to(ROOT)))

    def check_source():
        changed = set(git("diff", "--name-only", "HEAD").splitlines())
        changed.update(git("ls-files", "--others", "--exclude-standard").splitlines())
        assert not changed - allowed_changes, "commit source changes before running gates"
        assert git("rev-parse", "HEAD") == source, "source commit changed during gates"

    check_source()
    commands = [
        ("fmt", ["cargo", "fmt", "--all", "--", "--check"]),
        ("tests", ["cargo", "test", "--locked", "-p", "paseo-git", "-p", "paseo-daemon", "-j", "1"]),
        ("clippy", ["cargo", "clippy", "--locked", "-p", "paseo-git", "-p", "paseo-daemon", "--all-targets", "-j", "1", "--", "-D", "warnings"]),
        ("oracle", ["node", "scripts/rp-3f-pr-checkout-oracle.mjs", ORACLE_REPORT]),
        ("whitespace", ["git", "diff", "--check"]),
    ]
    before = json.loads(subprocess.check_output(["git", "show", "2bc7c147157d89c8b7235b339f9fc75cf74e98b7:scripts/pi_parallel_rust_paseo.json"], cwd=ROOT, text=True))
    after = json.loads((ROOT / "scripts/pi_parallel_rust_paseo.json").read_text())
    own = [task for task in after["subprojects"] if task["id"] == "rp-3f-pr-worktree-checkout"]
    after["subprojects"] = [task for task in after["subprojects"] if task["id"] != "rp-3f-pr-worktree-checkout"]
    assert len(own) == 1 and before == after, "only this task may be added to the versioned config"
    report = {
        "task": "rp-3f-pr-worktree-checkout", "sourceCommit": source,
        "otherTaskConfigPreserved": True,
        "sourceTree": git("rev-parse", "HEAD^{tree}"),
        "environment": {key: env[key] for key in ("CARGO_INCREMENTAL", "CARGO_TARGET_DIR", "RUST_TEST_THREADS")},
        "scope": "Offline isolated Git/Daemon backend acceptance; no full CLI or official UI acceptance, no performance/RSS claim.",
        "steps": [],
    }
    for name, command in commands:
        started = time.monotonic()
        log = logs / f"{name}.log"
        with log.open("wb") as output:
            result = subprocess.run(command, cwd=ROOT, env=env, stdout=output, stderr=subprocess.STDOUT, check=False)
        raw = log.read_bytes()
        check_source()
        step = {"name": name, "command": command, "returncode": result.returncode,
                "elapsedSeconds": round(time.monotonic() - started, 3), "logSha256": hashlib.sha256(raw).hexdigest()}
        if name == "tests":
            totals = re.findall(rb"test result: (?:ok|FAILED)\. (\d+) passed; (\d+) failed; (\d+) ignored", raw)
            step["totals"] = {"passed": sum(int(row[0]) for row in totals),
                              "failed": sum(int(row[1]) for row in totals),
                              "ignored": sum(int(row[2]) for row in totals), "testBinaries": len(totals)}
        report["steps"].append(step)
        report["passed"] = all(step["returncode"] == 0 for step in report["steps"])
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n")
        print(json.dumps({"step": name, "returncode": result.returncode, "elapsedSeconds": step["elapsedSeconds"]}), flush=True)
        if result.returncode:
            print(f"Details: {log}", flush=True)
            return result.returncode
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
