#!/usr/bin/python3
"""Offline process peer for daemon integration. No credential reads or network I/O."""
import json
import os
import signal
import subprocess
import sys
from pathlib import Path

provider = Path(sys.argv[0]).name.split("-")[0]
native = provider + "-offline-session"
log_path = os.environ["DAEMON_PEER_LOG"]


def log(kind, **fields):
    data = {"kind": kind, "provider": provider, **fields}
    fd = os.open(log_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
    try:
        os.write(fd, (json.dumps(data) + "\n").encode())
    finally:
        os.close(fd)


def emit(value):
    print(json.dumps(value, ensure_ascii=False), flush=True)


def descendant():
    child = subprocess.Popen([sys.executable, "-c", "import signal,time;signal.signal(signal.SIGTERM,signal.SIG_IGN);time.sleep(3600)"])
    log("descendant", pid=child.pid)


def pi_reply(message, data):
    emit({"type": "response", "id": message["id"], "command": message["type"], "success": True, "data": data})


log("spawn", pid=os.getpid(), home=os.environ["HOME"], cwd=os.getcwd())
turn = None
ordinal = 0
for line in sys.stdin:
    message = json.loads(line)
    kind = message.get("type") if provider != "codex" else message.get("method")
    if provider == "pi":
        if kind == "get_state":
            pi_reply(message, {"sessionId": native, "model": {"provider": "offline", "id": "fixture"}, "thinkingLevel": "off"})
        elif kind == "prompt":
            text = message["message"]
            log("prompt", text=text)
            pi_reply(message, {"agentInvoked": True})
            emit({"type": "message_start", "message": {"role": "assistant", "content": []}})
            emit({"type": "message_update", "assistantMessageEvent": {"type": "text_delta", "delta": "ready" if text == "hang" else text}})
            if text == "hang":
                descendant()
            else:
                emit({"type": "agent_end", "willRetry": False, "messages": []})
                emit({"type": "agent_settled"})
        elif kind == "abort":
            pi_reply(message, {})
            emit({"type": "agent_end", "willRetry": False, "messages": [{"role": "assistant", "stopReason": "aborted"}]})
            emit({"type": "agent_settled"})
        else:
            pi_reply(message, {})
    elif provider == "claude":
        if kind == "control_request":
            subtype = message["request"]["subtype"]
            emit({"type": "control_response", "response": {"subtype": "success", "request_id": message["request_id"], "response": {}}})
            if subtype == "initialize":
                emit({"type": "system", "subtype": "init", "session_id": native})
            elif subtype == "interrupt":
                emit({"type": "result", "subtype": "error_during_execution", "is_error": True, "session_id": native, "uuid": "interrupted"})
        elif kind == "user":
            ordinal += 1
            content = message["message"]["content"]
            text = content if isinstance(content, str) else content[0]["text"]
            log("prompt", text=text)
            emit({"type": "stream_event", "session_id": native, "event": {"type": "message_start", "message": {"id": f"m-{ordinal}"}}})
            emit({"type": "stream_event", "session_id": native, "event": {"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}})
            emit({"type": "stream_event", "session_id": native, "event": {"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "ready" if text == "hang" else text}}})
            if text == "hang":
                descendant()
            else:
                emit({"type": "result", "subtype": "success", "is_error": False, "session_id": native, "uuid": f"r-{ordinal}", "result": text})
    elif provider == "codex":
        if kind == "initialize":
            emit({"id": message["id"], "result": {"userAgent": "offline-peer"}})
        elif kind in ("thread/start", "thread/resume"):
            emit({"id": message["id"], "result": {"thread": {"id": native, "turns": []}, "cwd": os.getcwd()}})
        elif kind == "turn/start":
            ordinal += 1
            turn = f"native-turn-{ordinal}"
            text = message["params"]["input"][0]["text"]
            log("prompt", text=text)
            emit({"id": message["id"], "result": {"turn": {"id": turn, "status": "inProgress", "items": []}}})
            emit({"method": "item/agentMessage/delta", "params": {"threadId": native, "turnId": turn, "itemId": "m", "delta": "ready" if text == "hang" else text}})
            if text == "hang":
                descendant()
            else:
                emit({"method": "turn/completed", "params": {"threadId": native, "turnId": turn, "turn": {"id": turn, "status": "completed"}}})
        elif kind == "turn/interrupt":
            emit({"id": message["id"], "result": {}})
            emit({"method": "turn/completed", "params": {"threadId": native, "turnId": turn, "turn": {"id": turn, "status": "interrupted"}}})
