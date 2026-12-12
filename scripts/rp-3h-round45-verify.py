#!/usr/bin/env python3
"""Fixed-source child read stage: full workspace, strict checks, Node and WS/SDK oracles."""
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import runpy
import signal
import subprocess
import time

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "target/rp-3h-round45/gates"
BASE = runpy.run_path(str(ROOT / "scripts/rp-3h-round35-verify.py"))
ENV = BASE["ENV"]
CARGO = BASE["cargo"]
STEPS = [
    ("workspace-doc", CARGO("test", "--offline", "--locked", "--workspace", "--doc", "-j", "1")),
    ("workspace", CARGO("test", "--offline", "--locked", "--workspace", "--all-targets", "-j", "1")),
    ("clippy", CARGO("clippy", "--offline", "--locked", "--workspace", "--all-targets", "-j", "1", "--", "-D", "warnings")),
    ("fmt", ["cargo", "fmt", "--all", "--", "--check"]),
    ("build", CARGO("build", "--offline", "--locked", "--bin", "paseo-daemon", "-j", "1")),
    ("child-wire-sdk", CARGO("test", "--offline", "--locked", "-p", "paseo-daemon", "--lib", "provider_children_tests", "-j", "1", "--", "--nocapture")),
    ("list-wire-oracle", ["node", "scripts/rp-3h-subagents-list-e2e.mjs"]),
    *[(name + "-oracle", ["node", "scripts/rp-3h-" + name + "-oracle.mjs", "--check"])
      for name in ["child-pages", "child-retirement", "retirement", "rewind", "prompt-identity", "prompt-batch"]],
    ("workspace-doc-final", CARGO("test", "--offline", "--locked", "--workspace", "--doc", "-j", "1")),
]


def revision():
    return subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()


def clean():
    return not subprocess.check_output(["git", "status", "--porcelain"], cwd=ROOT).strip()


if __name__ == "__main__":
    OUT.mkdir(parents=True, exist_ok=True)
    lease = (OUT / "verify.lock").open("w")
    fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
    if not clean():
        raise SystemExit("Committed sources required")
    report = dict(revision=revision(), reference_prd="docs/prd/rp-3h-latest-v021-compat.md §61",
                  scope="Public persisted child reads only; native ingestion/push/activity/public rewind and final complete SDK/CLI/Relay/performance gates remain incomplete",
                  running=True, passed=False, external_models=False, production_access=False, steps=[])
    active = None

    def save():
        (OUT / "status.json").write_text(json.dumps(report, indent=2) + "\n")

    def unchanged():
        return revision() == report["revision"] and clean()

    def interrupted(sig, _frame):
        if active is not None and active.poll() is None:
            os.killpg(active.pid, signal.SIGTERM)
            try:
                active.wait(timeout=10)
            except subprocess.TimeoutExpired:
                os.killpg(active.pid, signal.SIGKILL)
                active.wait()
        report.update(running=False, passed=False, failed="interrupted", signal=sig)
        save()
        raise SystemExit(128 + sig)

    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, interrupted)
    for name, command in STEPS:
        if not unchanged():
            report["failed"] = "source_changed"
            break
        report.update(current=name, current_elapsed_seconds=0)
        save()
        print(json.dumps({"started": name}), flush=True)
        started = time.monotonic()
        log = OUT / (name + ".log")
        with log.open("wb") as output:
            active = subprocess.Popen(command, cwd=ROOT, env=ENV, stdout=output, stderr=subprocess.STDOUT, start_new_session=True)
            while True:
                try:
                    code = active.wait(timeout=20)
                    break
                except subprocess.TimeoutExpired:
                    report["current_elapsed_seconds"] = round(time.monotonic() - started, 1)
                    save()
                    print(json.dumps({"running": name, "seconds": report["current_elapsed_seconds"]}), flush=True)
                    if report["current_elapsed_seconds"] >= 2400:
                        interrupted(signal.SIGTERM, None)
        active = None
        data = log.read_bytes()
        step = dict(name=name, command=command, exit_code=code, passed=code == 0,
                    elapsed_seconds=round(time.monotonic() - started, 3), log_sha256=hashlib.sha256(data).hexdigest())
        if name in ("workspace", "child-wire-sdk"):
            tests = re.findall(rb"test result: (\w+)\. (\d+) passed; (\d+) failed; (\d+) ignored", data)
            step.update(suites=len(tests), passed_tests=sum(int(t[1]) for t in tests),
                        failed_tests=sum(int(t[2]) for t in tests), ignored=sum(int(t[3]) for t in tests))
            step["passed"] = step["passed"] and bool(tests) and step["passed_tests"] > 0 and step["failed_tests"] == step["ignored"] == 0
        if name == "child-wire-sdk" and code == 0:
            line = next((line for line in data.splitlines() if line.startswith(b"child_wire_sdk_oracle=")), None)
            native = json.loads(line.split(b"=", 1)[1]) if line else {}
            step["wire_sdk"] = native
            step["passed"] = (step["passed"] and native.get("passed") is True
                              and len(native.get("results", [])) == 4
                              and native.get("external_models") is False and native.get("production_access") is False
                              and b"child_session_oracle_cases=350; variants=7; restarted=true" in data)
        if name in ("child-pages-oracle", "child-retirement-oracle", "list-wire-oracle") and code == 0:
            native = json.loads(data.splitlines()[-1])
            required = {"child-pages-oracle": 350, "child-retirement-oracle": 17, "list-wire-oracle": 3}[name]
            step.update(oracle=native)
            step["passed"] = (step["passed"] and native.get("passed") is True and native.get("cases") == required
                              and native.get("external_models") is False and native.get("production_access") is False)
        report["steps"].append(step)
        save()
        print(json.dumps({"finished": name, "passed": step["passed"]}), flush=True)
        if not step["passed"]:
            report["failed"] = name
            break
    else:
        report["passed"] = True
    report.update(running=False, source_unchanged=unchanged())
    report["passed"] = report["passed"] and report["source_unchanged"]
    save()
    print(json.dumps({"passed": report["passed"], "steps": len(report["steps"])}), flush=True)
    raise SystemExit(0 if report["passed"] else 1)
