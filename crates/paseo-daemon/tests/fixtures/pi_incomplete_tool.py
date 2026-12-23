#!/usr/bin/python3
"""Offline truncation peer: no network, model invocation or credential reads."""
import json
import os
import sys
import uuid
from pathlib import Path

session = Path(sys.argv[sys.argv.index("--session") + 1])
if not session.exists() or not session.stat().st_size:
    session.parent.mkdir(parents=True, exist_ok=True)
    session.write_text(json.dumps({"type": "session", "version": 3,
                                  "id": str(uuid.uuid4()), "cwd": os.getcwd()}) + "\n")
native = json.loads(session.read_text().splitlines()[0])["id"]


def emit(value):
    print(json.dumps(value), flush=True)


for line in sys.stdin:
    command = json.loads(line)
    kind = command["type"]
    data = {"sessionId": native} if kind == "get_state" else {}
    if kind == "prompt":
        data = {"agentInvoked": True}
    emit({"type": "response", "id": command["id"], "command": kind,
          "success": True, "data": data})
    if kind != "prompt":
        continue
    phase = command["message"]
    if phase == "reconciled":
        emit({"type": "message_update", "assistantMessageEvent": {
            "type": "text_delta", "delta": "resumed without replay"}})
        emit({"type": "agent_end", "willRetry": False, "messages": []})
        emit({"type": "agent_settled"})
        continue
    if phase == "execution_result":
        # The side effect happens once; intentionally omit its execution result.
        with open(os.environ["OFFLINE_WRITE_MARKER"], "a") as marker:
            marker.write("write\n")
        emit({"type": "tool_execution_start", "toolCallId": "call-write",
              "toolName": "write", "args": {"path": "out.txt", "content": "once"}})
    else:
        args = '{"path":' if phase == "arguments" else '{"path":"out.txt"}'
        emit({"type": "message_update", "assistantMessageEvent": {
            "type": "toolcall_start", "id": "call-write", "name": "write",
            "arguments": args}})
    # Error message has no tool content: preserve the already observed partial call.
    emit({"type": "message_end", "message": {
        "role": "assistant", "content": [], "stopReason": "error",
        "errorMessage": "OpenAI Responses stream truncated PRIVATE"}})
    # Missing agent_end / agent_settled tests actual pipe EOF, not a fake terminal.
    sys.exit(0)
