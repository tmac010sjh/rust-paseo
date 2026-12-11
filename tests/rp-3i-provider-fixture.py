#!/usr/bin/python3
"""Offline catalog peer: explicit temporary control directory, no network or credentials."""
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

root = Path(os.environ["RP3I_FIXTURE_ROOT"])
assert root.is_absolute() and root.is_dir()
role = Path(sys.argv[0]).name.split("-")[0]
case_file = Path.cwd() / ".catalog-case"
case = case_file.read_text().strip() if case_file.exists() else "ok"


def record(kind, **fields):
    row = {"kind": kind, "role": role, "pid": os.getpid(), **fields}
    fd = os.open(root / "catalog.jsonl", os.O_APPEND | os.O_CREAT | os.O_WRONLY, 0o600)
    try:
        os.write(fd, (json.dumps(row) + "\n").encode())
    finally:
        os.close(fd)


record("spawn", cwd=os.getcwd(), args=sys.argv[1:])
assert Path(os.environ["HOME"]).is_relative_to(root)
model_id = "fixture-" + Path.cwd().name
if case == "fail":
    sys.stderr.write("synthetic-sensitive-diagnostic\n")
    sys.exit(23)
if case == "oversized":
    print("x" * (1024 * 1024 + 100), flush=True)
    time.sleep(10)
if case == "hang":
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    child = subprocess.Popen([sys.executable, "-c", "import signal,time; signal.signal(signal.SIGTERM,signal.SIG_IGN); time.sleep(30)"])
    record("child", child_pid=child.pid)
    time.sleep(30)

if role == "agy":
    if sys.argv[1:] == ["--help"]:
        sys.stderr.write("--print --input-format --output-format\n")
    elif sys.argv[1:] == ["models"]:
        print(json.dumps([{"id": model_id, "name": "Fixture Agy", "contextWindow": 4096}]))
    else:
        raise RuntimeError("unexpected catalog invocation")
    sys.exit(0)

assert role == "pi" and "--no-session" in sys.argv and "--mode" in sys.argv
assert os.environ["PI_OFFLINE"] == "1"
assert Path(os.environ["PI_CODING_AGENT_DIR"]).is_relative_to(root)
for line in sys.stdin:
    command = json.loads(line)
    record("request", command=command["type"])
    if command["type"] == "get_available_models":
        time.sleep(0.08)
        models = [{"provider": "offline", "id": model_id, "name": "Fixture Pi", "reasoning": True,
                   "contextWindow": 8192, "thinkingLevelMap": {"max": "max", "xhigh": None},
                   "must_not_escape": "synthetic-sensitive-metadata"}]
        data = {} if case == "missing-models" else {"models": models}
    elif command["type"] == "get_state":
        data = {"model": {"provider": "offline", "id": model_id}, "thinkingLevel": "medium"}
    else:
        raise RuntimeError("catalog must not send prompts or create sessions")
    print(json.dumps({"type": "response", "id": command["id"], "success": True, "data": data}), flush=True)
