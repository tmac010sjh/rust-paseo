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
    if case == "responses_truncated":
        send({"type": "agent_end", "willRetry": False, "messages": [{
            "role": "assistant", "stopReason": "error", "content": [],
            "errorMessage": "OpenAI Responses stream completed with an unfinished tool call: write (call_responses|fc_1)",
        }]})
        sys.exit(0)
    if case == "missing_write_result":
        send({"type": "tool_execution_start", "toolCallId": "call-write",
              "toolName": "write", "args": {}})
        sys.exit(0)
    if case == "truncated_tool_call":
        # A valid JSON prefix that stops inside tool arguments is not a complete
        # Pi JSONL event. The adapter must fail closed instead of publishing a
        # partially assembled call or treating EOF as a successful turn.
        sys.stdout.buffer.write(
            b'{"type":"message_end","message":{"role":"assistant","content":'
            b'[{"type":"toolCall","id":"partial-tool","name":"bash",'
            b'"arguments":{"command":"echo partial"}'
        )
        sys.stdout.buffer.flush()
        sys.exit(0)
    if case.startswith("http_"):
        _, status, outcome = case.split("_")
        error = f"HTTP {status}: offline upstream detail"
        send({"type": "message_update", "assistantMessageEvent": {"type": "text_delta", "delta": "partial"}})
        for attempt in range(1, 3):
            send({"type": "auto_retry_end", "success": False, "finalError": error})
            send({"type": "agent_end", "willRetry": True, "messages": []})
            send({"type": "auto_retry_start", "attempt": attempt + 1})
        if outcome == "failed" and message != "recover":
            send({"type": "auto_retry_end", "success": False, "finalError": error})
        send({"type": "agent_end", "willRetry": False, "messages": []})
        send({"type": "agent_settled"})
        return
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
session_path = Path(sys.argv[sys.argv.index("--session") + 1]) if "--session" in sys.argv else None
if session_path:
    # Real Pi writes this durable identity before the first turn. The daemon
    # validates it before accepting a persisted provider handle.
    session_path.parent.mkdir(parents=True, exist_ok=True)
    if not session_path.exists() or session_path.stat().st_size == 0:
        session_path.write_text(json.dumps({
            "type": "session", "id": "fake-session", "cwd": os.getcwd(),
        }) + "\n")


def multi_prompt(command):
    message = command["message"]
    record(os.environ.get("FAKE_PROMPT_LOG"), message)
    if message == "reject":
        response(command, error="fixture prompt rejected")
        return
    if message == "no-turn":
        response(command, {"agentInvoked": False})
        return
    response(command, {"agentInvoked": True})
    if session_path:
        previous = session_path.read_text() if session_path.exists() else ""
        record(str(session_path), {"type": "message", "message": {"role": "user", "content": message}})
        if message == "history":
            message = previous
    if message == "crash":
        sys.exit(31)
    send({"type": "message_start", "message": {"role": "assistant", "content": []}})
    send({"type": "message_update", "assistantMessageEvent": {"type": "text_delta", "delta": message}})
    if message != "hang":
        send({"type": "agent_end", "willRetry": False, "messages": []})
        send({"type": "agent_settled"})


def exit_during_turn(command):
    phase = command["message"]
    record(os.environ["FAKE_PROMPT_LOG"], phase)
    if phase == "before_ack":
        os._exit(31)

    # Split a sensitive label across the 4 KiB stderr reader boundary.
    # Even the otherwise safe "denied" on that line must disappear.
    os.write(2, b"provider error\npass".rjust(4096))
    ack = {"type": "response", "id": command["id"], "success": True,
           "data": {"agentInvoked": True}}
    frame = {"type": "message_update", "assistantMessageEvent": {
        "type": "text_delta", "delta": "tail 🌏"}}
    data = (json.dumps(ack) + "\n" + json.dumps(frame, ensure_ascii=False) + "\n").encode()
    cut = data.index("🌏".encode()) + 2
    # One atomic write. Only the caller observing the ack can release the suffix.
    os.write(1, data[:cut])
    assert json.loads(next(sys.stdin))["type"] == "get_state"  # leave pending
    clear = json.loads(next(sys.stdin))
    assert clear["type"] == "clear_queue"
    os.write(2, b"word denied\nconnec")
    os.write(1, data[cut:])
    response(clear, {})
    abort = json.loads(next(sys.stdin))
    assert abort["type"] == "abort"
    os.write(2, b"tion refused")
    if phase != "before_abort_ack":
        response(abort, {})
    if phase == "settled":
        send({"type": "agent_settled"})
    os._exit(31)


if mode == "json":
    prompt(sys.argv[-1])
    sys.exit(0)

for line in sys.stdin:
    command = json.loads(line)
    kind = command["type"]
    if kind == "get_state":
        if case == "stubborn_handshake":
            signal.signal(signal.SIGTERM, signal.SIG_IGN)
            child = subprocess.Popen([sys.executable, "-c",
                "import signal,time;signal.signal(signal.SIGTERM,signal.SIG_IGN);time.sleep(60)"])
            Path(os.environ["FAKE_CHILD_PID"]).write_text(str(child.pid))
            while True:
                time.sleep(0.01)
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
        if case == "multi_exit" and command["message"] != "recover":
            exit_during_turn(command)
        elif case.startswith("multi"):
            multi_prompt(command)
        else:
            response(command, {"agentInvoked": True})
            prompt(command["message"])
    elif kind == "clear_queue":
        if case == "multi_legacy_queue":
            response(command, error="Unknown command: clear_queue")
        else:
            response(command, {})
    elif kind == "get_commands":
        response(command, {"commands": []})
    elif kind == "get_session_stats":
        response(command, {"tokens": {"input": 0, "output": 0}, "cost": 0})
    elif kind == "steer":
        if case.startswith("multi"):
            if command["message"] == "reject":
                response(command, error="No active turn to steer")
            elif command["message"] != "timeout":
                response(command, {})
                send({"type":"message_update", "assistantMessageEvent":{"type":"text_delta", "delta":command["message"]}})
                send({"type":"agent_end", "willRetry":False, "messages":[]})
                send({"type":"agent_settled"})
    elif kind == "abort":
        record(os.environ.get("FAKE_ABORT_LOG"), command)
        response(command, {})
        if case.startswith("multi"):
            if case != "multi_abort_hang":
                send({"type":"agent_end", "willRetry":False, "messages":[{"role":"assistant", "stopReason":"aborted"}]})
                send({"type":"agent_settled"})
        elif case != "abort_hang":
            sys.exit(0)
