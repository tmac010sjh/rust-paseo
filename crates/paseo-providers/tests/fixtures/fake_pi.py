#!/usr/bin/env python3
"""Offline Pi protocol double; no model, config, credentials or network access."""
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

case = os.environ.get("FAKE_PI_CASE", "stream")


def record(path, value):
    if path:
        fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
        try:
            os.write(fd, (json.dumps(value, ensure_ascii=False) + "\n").encode())
        finally:
            os.close(fd)


record(os.environ.get("FAKE_SPAWN_LOG"), {"pid": os.getpid()})
record(os.environ.get("FAKE_LAUNCH_LOG"), {
    "args": sys.argv[1:], "cwd": os.getcwd(),
    "env": {key: os.environ.get(key) for key in (
        "HOME", "PI_CODING_AGENT_DIR", "PI_OFFLINE", "FAKE_INJECT")},
})

if case in ("abort_hang", "child", "orphan"):
    signal.signal(signal.SIGTERM, signal.SIG_IGN)


def send(frame):
    data = (json.dumps(frame, ensure_ascii=False) + "\n").encode()
    if case == "split":
        # Split UTF-8 code points and JSON tokens across writes.
        for offset in range(0, len(data), 3):
            sys.stdout.buffer.write(data[offset:offset + 3])
            sys.stdout.buffer.flush()
    else:
        sys.stdout.buffer.write(data)
        sys.stdout.buffer.flush()


def response(command, data=None, error=None):
    frame = {"type": "response", "id": command.get("id"),
             "command": command["type"], "success": error is None}
    frame["error" if error is not None else "data"] = error if error is not None else data
    send(frame)


def prompt(message):
    record(os.environ.get("FAKE_PROMPT_LOG"), message)
    if case == "crash":
        # More than an OS pipe: failure to drain stderr would hang this test.
        sys.stderr.write("fake-sensitive-value " * 32000)
        sys.stderr.flush()
        sys.exit(23)
    if case == "malformed":
        sys.stdout.write("not-json fake-sensitive-value\n")
        sys.stdout.flush()
        return
    if case == "oversized":
        sys.stdout.write("x" * 8192 + "\n")
        sys.stdout.flush()
        return
    if case in ("child", "orphan"):
        child = subprocess.Popen([sys.executable, "-c",
            "import signal,time;signal.signal(signal.SIGTERM,signal.SIG_IGN);time.sleep(3600)"])
        Path(os.environ["FAKE_CHILD_PID"]).write_text(str(child.pid))
    if case == "orphan":
        sys.exit(19)
    if case == "flood":
        while True:
            send({"type": "message_update", "assistantMessageEvent": {
                "type": "text_delta", "delta": "x" * 256}})
    if case in ("hang", "abort_hang", "child"):
        send({"type": "message_update", "assistantMessageEvent": {
            "type": "text_delta", "delta": "ready"}})
        return
    for line in Path(os.environ["FAKE_FIXTURE"]).read_text().splitlines():
        frame = json.loads(line)
        # Replace strings structurally, not by injecting prompt into serialized JSON.
        def replace(value):
            if isinstance(value, str):
                return value.replace("@PROMPT@", message)
            if isinstance(value, list):
                return [replace(v) for v in value]
            if isinstance(value, dict):
                return {k: replace(v) for k, v in value.items()}
            return value
        send(replace(frame))


mode = sys.argv[sys.argv.index("--mode") + 1]
if mode == "json":
    prompt(sys.argv[-1])
    sys.exit(0)

for line in sys.stdin:
    command = json.loads(line)
    kind = command["type"]
    if kind == "get_state":
        if case == "hang_handshake":
            continue
        if case == "bad_handshake":
            response(command, error="state unavailable")
            continue
        # An unrelated response must not satisfy the requested id.
        send({"type": "response", "id": "unrelated", "success": True, "data": {}})
        response(command, {
            "model": {"provider": "xc", "id": "gpt-6.1-sol"},
            "thinkingLevel": "max", "sessionId": "fake-session",
        })
    elif kind == "get_available_models":
        time.sleep(0.08)
        if case == "catalog_timeout":
            continue
        if case == "catalog_error":
            response(command, error="offline catalog unavailable")
        else:
            response(command, {"models": [{"provider": "xc", "id": "gpt-6.1-sol",
                "name": "fixture model", "reasoning": True,
                "thinkingLevelMap": {"max": "max"}}]})
    elif kind == "prompt":
        response(command, {"agentInvoked": True})
        prompt(command["message"])
    elif kind == "abort":
        record(os.environ.get("FAKE_ABORT_LOG"), command)
        response(command, {})
        if case != "abort_hang":
            sys.exit(0)
