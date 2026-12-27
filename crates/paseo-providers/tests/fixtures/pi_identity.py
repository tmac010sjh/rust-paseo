#!/usr/bin/python3
"""Pi control peer with an initially unidentified session and a rejected queue clear."""
import json
import sys


def emit(**fields):
    print(json.dumps(fields), flush=True)


def identity(value):
    emit(type="extension_ui_request", method="notify",
         message="paseo_submitted_user_entry " + json.dumps({"id": value}))


with open("commands", "w", encoding="utf8") as log:
    for line in sys.stdin:
        request = json.loads(line)
        kind = request["type"]
        rpc = request["id"]
        print(kind, rpc, file=log, flush=True)
        if kind == "get_state":
            state = {} if rpc == "open-state" else {"sessionId": "local", "thinkingLevel": "medium"}
            emit(type="response", id=rpc, success=True, data=state)
        elif kind == "prompt":
            text = request["message"]
            if text == "reject":
                emit(type="response", id=rpc, success=False, error="declined")
                continue
            emit(type="response", id=rpc, success=True, data={"agentInvoked": True})
            identity({"empty": "", "too-long": "🌐" * 256 + "x", "limit": "🌐" * 256}[text])
        elif kind == "clear_queue":
            emit(type="response", id=rpc, success=False, error="queue locked")
        elif kind == "steer":
            identity("later")
            emit(type="response", id=rpc, success=True)
            emit(type="agent_end", messages=[])
        elif kind == "abort" and rpc == "cancel":
            break
        else:
            raise AssertionError("unexpected RPC")
