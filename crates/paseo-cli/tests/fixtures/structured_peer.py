#!/usr/bin/python3
"""Offline pi process peer for CLI structured-output integration tests."""
import json
import os
import sys
from pathlib import Path

session_file = Path(sys.argv[sys.argv.index('--session') + 1]) if '--session' in sys.argv else None
session_id = 'structured-offline'
if session_file:
    if session_file.exists() and session_file.stat().st_size:
        session_id = json.loads(session_file.read_text().splitlines()[0])['id']
    else:
        session_file.write_text(json.dumps({'type': 'session', 'version': 3, 'id': session_id, 'cwd': os.getcwd()}) + '\n')
ordinal = 0


def emit(value):
    print(json.dumps(value), flush=True)


def reply(message, data):
    emit({"type": "response", "id": message["id"], "command": message["type"], "success": True, "data": data})


for line in sys.stdin:
    message = json.loads(line)
    kind = message["type"]
    if kind == "get_state":
        reply(message, {"sessionId": session_id, "model": {"provider": "offline", "id": "fixture"}, "thinkingLevel": "off"})
    elif kind == "prompt":
        ordinal += 1
        text = message["message"]
        fd = os.open(os.environ["DAEMON_PEER_LOG"], os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        try:
            os.write(fd, (json.dumps({"kind": "prompt", "text": text}) + "\n").encode())
        finally:
            os.close(fd)
        reply(message, {"agentInvoked": True})
        scenario = text.splitlines()[0]
        emit({"type": "message_start", "message": {"role": "assistant", "content": []}})
        if scenario == "structured-timeout":
            continue
        if scenario == "structured-invalid" or (scenario == "structured-retry" and "Previous response was invalid" not in text):
            response = '{"ok":"wrong type","count":0}'
        elif scenario == "structured-malformed":
            response = "no JSON in this response"
        elif scenario == "structured-empty":
            response = ""
        elif scenario == "structured-fenced":
            response = 'Result follows:\n```json\n{"ok":true,"count":2}\n```\nDone.'
        else:
            response = 'Result: {"ok":true,"count":2} End.'
        if response:
            emit({"type": "message_update", "assistantMessageEvent": {"type": "text_delta", "delta": response}})
        emit({"type": "agent_end", "willRetry": False, "messages": []})
        emit({"type": "agent_settled"})
    else:
        reply(message, {})
        if kind == "abort":
            emit({"type": "agent_end", "willRetry": False, "messages": [{"role": "assistant", "stopReason": "aborted"}]})
            emit({"type": "agent_settled"})
