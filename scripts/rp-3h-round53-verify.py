#!/usr/bin/env python3
"""Fixed-source Search/Fetch child detail stage, compat PRD §66; isolated offline peers only."""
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
OUT = ROOT / "target/rp-3h-round53/gates"
BASE = runpy.run_path(str(ROOT / "scripts/rp-3h-round47-verify.py"))
ENV = BASE["ENV"]
CARGO = BASE["CARGO"]
STEPS = [("provider-all", CARGO("test", "--offline", "--locked", "-p", "paseo-providers", "--all-targets", "-j", "1")), *BASE["STEPS"][:-1],
         ("task-progress-repro", ["python3", "scripts/rp-3h-task-progress-repro.py"]),
         ("provider-sidechain", CARGO("test", "--offline", "--locked", "-p", "paseo-providers", "--test", "claude_sidechain", "-j", "1")),
         ("child-sidechain-oracle", ["node", "scripts/rp-3h-child-sidechain-oracle.mjs"]),
         ("provider-search-fetch", CARGO("test", "--offline", "--locked", "-p", "paseo-providers", "--test", "claude_child_search", "-j", "1")),
         ("child-search-oracle", ["node", "scripts/rp-3h-child-search-oracle.mjs"]),
         BASE["STEPS"][-1]]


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
    report = dict(revision=revision(), reference_prd="docs/prd/rp-3h-latest-v021-compat.md §66",
                  scope="Child-only Search/Fetch schemas, twelve aliases, loading/result/failed cards, retry after budget or reference mapper rejection, plus prior sidechain/task/usage/writer/owner contracts. Parent settled cards, presentation, restored identity, background runtime lifetime and public rewind remain incomplete; features stay closed. This is a stage, not final SDK/CLI/Relay/performance acceptance.",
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
        if name in ("provider-all", "workspace", "child-wire-sdk", "provider-task", "provider-sidechain", "provider-search-fetch", "child-writer", "child-owners"):
            tests = re.findall(rb"test result: (\w+)\. (\d+) passed; (\d+) failed; (\d+) ignored", data)
            step.update(suites=len(tests), passed_tests=sum(int(t[1]) for t in tests),
                        failed_tests=sum(int(t[2]) for t in tests), ignored=sum(int(t[3]) for t in tests))
            step["passed"] = step["passed"] and bool(tests) and step["passed_tests"] > 0 and step["failed_tests"] == step["ignored"] == 0
        if name in ("workspace-doc", "workspace-doc-final"):
            tests = re.findall(rb"test result: (\w+)\. (\d+) passed; (\d+) failed; (\d+) ignored", data)
            crates = re.findall(rb"Doc-tests (\w+)", data)
            step.update(suites=len(tests), passed_tests=sum(int(t[1]) for t in tests),
                        failed_tests=sum(int(t[2]) for t in tests), ignored=sum(int(t[3]) for t in tests))
            step["passed"] = (step["passed"] and crates == [b"paseo_cli", b"paseo_daemon", b"paseo_git", b"paseo_protocol", b"paseo_providers", b"paseo_pty", b"paseo_relay", b"paseo_storage", b"vt100"]
                              and len(tests) == len(crates) and step["passed_tests"] == 2
                              and all(t[0] == b"ok" and int(t[2]) == int(t[3]) == 0 for t in tests))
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
                              and live.get("progressSubtitle") is True and live.get("subtitleDeduplication") is True
                              and live.get("notificationUsageBeforeStatus") is True
                              and all(live.get(key) is True for key in ("sidechainCanonicalAlias", "sidechainText", "sidechainReasoning", "sidechainTools", "sidechainEdit", "sidechainWrite", "sidechainSearch", "sidechainFetch", "sidechainHandback", "sidechainProjectedPage"))
                              and all(sdk.get("progressSubtitle") is True for sdk in live.get("sdks", []))
                              and live.get("external_models") is False and live.get("production_access") is False)
        expected_cases = {"child-live-oracle": 16, "child-events-oracle": 120, "child-pages-oracle": 350,
                          "child-retirement-oracle": 17, "list-wire-oracle": 3, "child-sidechain-oracle": 58, "child-search-oracle": 169}
        if name in expected_cases and code == 0:
            native = json.loads(data.splitlines()[-1])
            step.update(oracle=native)
            step["passed"] = (step["passed"] and native.get("passed") is True and native.get("cases") == expected_cases[name]
                              and native.get("external_models") is False and native.get("production_access") is False)
            if name == "child-live-oracle":
                step["passed"] = step["passed"] and native.get("steps") == 87
            if name == "child-sidechain-oracle":
                step["passed"] = step["passed"] and native.get("steps") == 194
            if name == "child-search-oracle":
                step["passed"] = step["passed"] and native.get("steps") == 872
            if name == "child-events-oracle":
                step["passed"] = step["passed"] and native.get("activity") == 40
        if name == "task-progress-repro" and code == 0:
            native = json.loads(data.splitlines()[-1])
            step.update(repro=native)
            step["passed"] = (step["passed"] and native.get("passed") is True and native.get("revision") == report["revision"]
                              and native.get("frames") == 3 and native.get("actual") == native.get("expected")
                              and native.get("source_sha256") == hashlib.sha256((ROOT / "crates/paseo-providers/src/claude_children.rs").read_bytes()).hexdigest()
                              and native.get("verifier_sha256") == hashlib.sha256((ROOT / "scripts/rp-3h-task-progress-repro.py").read_bytes()).hexdigest()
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
