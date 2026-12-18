#!/usr/bin/python3
"""Offline Pi RPC peer for bug-20261216-820e82; no network or credential reads."""
import json
import os
import sys
import uuid
from pathlib import Path

session = Path(sys.argv[sys.argv.index("--session") + 1])
if not session.stat().st_size:
    session.write_text(json.dumps({"type": "session", "version": 3,
                                   "id": str(uuid.uuid4()), "cwd": os.getcwd()}) + "\n")
native = json.loads(session.read_text().splitlines()[0])["id"]


def emit(value):
    print(json.dumps(value, ensure_ascii=False), flush=True)


for line in sys.stdin:
    command = json.loads(line)
    kind = command["type"]
    data = {}
    if kind == "get_state":
        data = {"sessionId": native}
    elif kind == "prompt":
        data = {"agentInvoked": True}
    emit({"type": "response", "id": command["id"], "command": kind,
          "success": True, "data": data})
    if kind != "prompt":
        continue
    tool = command["message"]
    args = {"path": "status.json"} if tool == "read" else {"command": "offline"}
    call_id = "codemode/nested-read" if tool == "read" else "output-call"
    output = os.environ["OFFLINE_TOOL_OUTPUT"]
    emit({"type": "tool_execution_start", "toolCallId": call_id, "toolName": tool, "args": args})
    emit({"type": "tool_execution_update", "toolCallId": call_id,
          "partialResult": {"content": [{"type": "text", "text": output}]}})
    emit({"type": "tool_execution_end", "toolCallId": call_id, "toolName": tool,
          "result": {"content": [{"type": "text", "text": output}]}, "isError": False})
    emit({"type": "message_update", "assistantMessageEvent": {"type": "text_delta", "delta": "after-tool"}})
    emit({"type": "agent_end", "willRetry": False, "messages": []})
    emit({"type": "agent_settled"})
