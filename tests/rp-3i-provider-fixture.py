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
case_file = Path.cwd() / (".catalog-case-" + role)
if not case_file.exists():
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

if case == "bad-json":
    print("{broken", flush=True)
    time.sleep(10)

if role == "claude":
    args = sys.argv[1:]
    def option(name):
        if name in args:
            return args[args.index(name) + 1]
        return next((arg[len(name) + 1:] for arg in args if arg.startswith(name + "=")), None)
    assert "--no-session-persistence" in args
    assert option("--tools") == ""
    assert "--strict-mcp-config" in args
    if option("--mcp-config") is not None:
        assert json.loads(option("--mcp-config")) == {"mcpServers": {}}
    assert json.loads(option("--settings")) == {"disableAllHooks": True}
    assert option("--setting-sources") == "user"
    assert Path(os.environ["CLAUDE_CONFIG_DIR"]).is_relative_to(root)
    for line in sys.stdin:
        command = json.loads(line)
        assert command["type"] == "control_request"
        assert command["request"]["subtype"] == "initialize"
        record("request", command="initialize")
        time.sleep(0.08)
        data = {} if case == "missing-models" else {"models": [{"value": model_id, "displayName": "Fixture Claude", "description": "Offline discovery", "resolvedModel": "offline-resolved", "account": "synthetic-sensitive-metadata"}]}
        print(json.dumps({"type": "control_response", "response": {"subtype": "success", "request_id": command["request_id"], "response": data}}), flush=True)
    sys.exit(0)

if role == "codex":
    assert sys.argv[1:] == ["app-server"]
    assert Path(os.environ["CODEX_HOME"]).is_relative_to(root)
    initialized = False
    handshake = False
    page = 0
    for line in sys.stdin:
        command = json.loads(line)
        method = command["method"]
        record("request", command=method)
        if method == "initialize":
            assert not handshake
            handshake = True
            result = {"userAgent": "offline-codex/0.100.0"}
        elif method == "initialized":
            assert handshake
            initialized = True
            continue
        elif method == "model/list":
            assert initialized
            page += 1
            time.sleep(0.08)
            result = {} if case == "missing-models" else {"data": [{"id": model_id + ("-page2" if page == 2 else ""), "displayName": "Fixture Codex", "isDefault": True, "defaultReasoningEffort": "medium", "supportedReasoningEfforts": [{"reasoningEffort": "high"}], "account": "synthetic-sensitive-metadata"}]}
            if case in ["pagination", "cursor-loop"]:
                if page == 1 or case == "cursor-loop":
                    result["nextCursor"] = "offline-page2"
                if page == 2:
                    assert command["params"]["cursor"] == "offline-page2"
        elif method == "getUserSavedConfig":
            if case in ["config-fallback", "config-unsupported", "config-denied"]:
                print(json.dumps({"id": command["id"], "error": {"code": -32000 if case == "config-denied" else -32601, "message": "offline unsupported"}}), flush=True)
                continue
            result = {"config": {"model": model_id + ("-page2" if case == "pagination" else ""), "private": "synthetic-sensitive-settings"}}
            if case == "saved-config":
                result["config"]["modelReasoningEffort"] = "high"
        elif method == "config/read":
            if case in ["config-unsupported", "config-denied"]:
                print(json.dumps({"id": command["id"], "error": {"code": -32000 if case == "config-denied" else -32601, "message": "offline unsupported"}}), flush=True)
                continue
            result = {} if case == "bad-config" else {"config": {"model": model_id, "model_reasoning_effort": "medium", "private": "synthetic-sensitive-settings"}}
        else:
            raise RuntimeError("no threads, prompts, tools or session writes allowed")
        print(json.dumps({"id": command["id"], "result": result}), flush=True)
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
