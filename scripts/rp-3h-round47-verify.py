#!/usr/bin/env python3
"""Fixed-source native child write/push stage, compat PRD §62; isolated offline peers only."""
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
OUT = ROOT / "target/rp-3h-round47/gates"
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
    ("provider-task", CARGO("test", "--offline", "--locked", "-p", "paseo-providers", "--test", "claude_children", "-j", "1")),
    ("child-writer", CARGO("test", "--offline", "--locked", "-p", "paseo-daemon", "--lib", "child_writer_tests", "-j", "1")),
    ("child-owners", CARGO("test", "--offline", "--locked", "-p", "paseo-daemon", "--lib", "checkout_events::tests", "-j", "1")),
    ("list-wire-oracle", ["node", "scripts/rp-3h-subagents-list-e2e.mjs"]),
    *[(name + "-oracle", ["node", "scripts/rp-3h-" + name + "-oracle.mjs", "--check"])
      for name in ["child-live", "child-events", "child-pages", "child-retirement", "retirement", "rewind", "prompt-identity", "prompt-batch"]],
    ("workspace-doc-final", CARGO("test", "--offline", "--locked", "--workspace", "--doc", "-j", "1")),
]


def revision():
    return subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()


def clean():
    return not subprocess.check_output(["git", "status", "--porcelain"], cwd=ROOT).strip()


def embedded_report(data, marker):
    match = re.search(re.escape(marker.encode()) + rb"=(\{[^\r\n]+\})", data)
    return json.loads(match[1]) if match else {}


if __name__ == "__main__":
    OUT.mkdir(parents=True, exist_ok=True)
    lease = (OUT / "verify.lock").open("w")
    fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
    if not clean():
        raise SystemExit("Committed sources required")
    report = dict(revision=revision(), reference_prd="docs/prd/rp-3h-latest-v021-compat.md §62",
                  scope="Native Claude task declaration/prompt/status; fenced durable child writes, ownership/capability push, activity and ordered retirement removes. Full sidechain ingestion, background runtime lifetime, public rewind and final SDK/CLI/Relay/performance gates remain incomplete; features stay closed.",
                  running=True, passed=False, network="random loopback only", external_models=False, production_access=False, steps=[])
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
        if name in ("workspace", "child-wire-sdk", "provider-task", "child-writer", "child-owners"):
            tests = re.findall(rb"test result: (\w+)\. (\d+) passed; (\d+) failed; (\d+) ignored", data)
            step.update(suites=len(tests), passed_tests=sum(int(t[1]) for t in tests),
                        failed_tests=sum(int(t[2]) for t in tests), ignored=sum(int(t[3]) for t in tests))
            step["passed"] = step["passed"] and bool(tests) and step["passed_tests"] > 0 and step["failed_tests"] == step["ignored"] == 0
        if name == "child-wire-sdk" and code == 0:
            pages = embedded_report(data, "child_wire_sdk_oracle")
            live = embedded_report(data, "child_live_wire_oracle")
            step.update(wire_sdk=pages, native_task_wire=live)
            step["passed"] = (step["passed"] and pages.get("passed") is True
                              and len(pages.get("results", [])) == 4
                              and pages.get("external_models") is False and pages.get("production_access") is False
                              and b"child_session_oracle_cases=350; variants=7; restarted=true" in data
                              and live.get("passed") is True and len(live.get("sdks", [])) == 2
                              and live.get("owners") == 2 and live.get("releaseFence") is True
                              and live.get("external_models") is False and live.get("production_access") is False)
        expected_cases = {"child-live-oracle": 14, "child-events-oracle": 120, "child-pages-oracle": 350,
                          "child-retirement-oracle": 17, "list-wire-oracle": 3}
        if name in expected_cases and code == 0:
            native = json.loads(data.splitlines()[-1])
            step.update(oracle=native)
            step["passed"] = (step["passed"] and native.get("passed") is True and native.get("cases") == expected_cases[name]
                              and native.get("external_models") is False and native.get("production_access") is False)
            if name == "child-live-oracle":
                step["passed"] = step["passed"] and native.get("steps") == 41
            if name == "child-events-oracle":
                step["passed"] = step["passed"] and native.get("activity") == 40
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
