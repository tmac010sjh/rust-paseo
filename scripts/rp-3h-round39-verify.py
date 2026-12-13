#!/usr/bin/env python3
"""Fixed-revision Storage fork identity gates, compat PRD §§54–55.

This stage does not replace final workspace/client/native/performance acceptance.
"""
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
OUT = ROOT / "target/rp-3h-round39/stage"
GATE = runpy.run_path(str(ROOT / "scripts/rp-3h-round35-verify.py"))
ENV = dict(GATE["ENV"], PYTHONDONTWRITEBYTECODE="1")
CARGO = GATE["cargo"]
STEPS = [
    ("storage", CARGO("test", "--offline", "--locked", "-p", "paseo-storage", "--all-targets", "-j", "1")),
    ("providers", CARGO("test", "--offline", "--locked", "-p", "paseo-providers", "--all-targets", "-j", "1")),
    ("daemon-consumers", CARGO("test", "--offline", "--locked", "-p", "paseo-daemon", "--lib", "-j", "1")),
    ("clippy", CARGO("clippy", "--offline", "--locked", "--workspace", "--all-targets", "-j", "1", "--", "-D", "warnings")),
    ("fmt", ["cargo", "fmt", "--all", "--", "--check"]),
    *[(name + "-oracle", ["node", "scripts/rp-3h-" + name + "-oracle.mjs", "--check"])
      for name in ["claude-rebind", "prompt-batch", "prompt-identity", "retirement", "rewind", "switch-intent"]],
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
        raise SystemExit("Stage gates require committed sources")
    result = dict(revision=revision(), reference_prd="docs/prd/rp-3h-latest-v021-compat.md §§54–55",
                  scope="Immutable Storage identity references, prepared Claude file -> control redo, receipt/import/batch and fork recovery; Daemon/public rewind and final full gates remain incomplete",
                  running=True, passed=False, external_models=False, production_access=False, steps=[])
    active = None

    def save():
        (OUT / "status.json").write_text(json.dumps(result, indent=2) + "\n")

    def unchanged():
        return revision() == result["revision"] and clean()

    def stop(signum, _frame):
        if active is not None and active.poll() is None:
            os.killpg(active.pid, signal.SIGTERM)
            try:
                active.wait(timeout=10)
            except subprocess.TimeoutExpired:
                os.killpg(active.pid, signal.SIGKILL)
                active.wait()
        result.update(running=False, passed=False, failed="interrupted", signal=signum)
        save()
        raise SystemExit(128 + signum)

    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, stop)
    for name, command in STEPS:
        if not unchanged():
            result["failed"] = "source_changed"
            break
        result.update(current=name, current_elapsed_seconds=0)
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
                    result["current_elapsed_seconds"] = round(time.monotonic() - started, 1)
                    save()
                    print(json.dumps({"running": name, "seconds": result["current_elapsed_seconds"]}), flush=True)
                    if result["current_elapsed_seconds"] >= 1800:
                        stop(signal.SIGTERM, None)
        active = None
        data = log.read_bytes()
        step = dict(name=name, command=command, exit_code=code, passed=code == 0,
                    elapsed_seconds=round(time.monotonic() - started, 3), log_sha256=hashlib.sha256(data).hexdigest())
        if name in ("storage", "providers", "daemon-consumers"):
            matches = re.findall(rb"test result: (\w+)\. (\d+) passed; (\d+) failed; (\d+) ignored", data)
            step.update(suites=len(matches), passed_tests=sum(int(m[1]) for m in matches),
                        failed_tests=sum(int(m[2]) for m in matches), ignored=sum(int(m[3]) for m in matches))
            step["passed"] = step["passed"] and bool(matches) and step["passed_tests"] > 0 and step["failed_tests"] == step["ignored"] == 0
        result["steps"].append(step)
        save()
        print(json.dumps({"finished": name, "passed": step["passed"]}), flush=True)
        if not step["passed"]:
            result["failed"] = name
            break
    else:
        result["passed"] = True
    result.update(running=False, source_unchanged=unchanged())
    result["passed"] = result["passed"] and result["source_unchanged"]
    save()
    print(json.dumps({"passed": result["passed"], "steps": len(result["steps"])}), flush=True)
    raise SystemExit(0 if result["passed"] else 1)
