#!/usr/bin/env python3
"""Offline Pi protocol peer. All ordering is pipe-driven, not sleep-driven."""
import json
import sys


def send(**frame):
    print(json.dumps(frame), flush=True)


def identity(value):
    send(type="extension_ui_request", method="notify",
         message="paseo_submitted_user_entry " + json.dumps({"id": value}))


for line in sys.stdin:
    command = json.loads(line)
    kind = command["type"]
    reply = dict(type="response", command=kind, id=command["id"])
    if kind == "get_state":
        send(**reply, success=True, data={"sessionId": "offline"})
        continue
    with open("order", "a", encoding="ascii") as trace:
        print(kind, file=trace)
    if kind == "prompt":
        case = command["message"]
        if case == "reject":
            send(type="response", id="unrelated", success=True, data={})
            send(**reply, success=False, error="refused")
            send(type="agent_end", messages=[])
        elif case == "no-turn":
            send(**reply, success=True, data={"agentInvoked": False})
        elif case == "identity":
            identity("first")
            send(**reply, success=True, data={"agentInvoked": True})
            identity("steer")
            send(type="agent_end", messages=[])
        else:
            send(**reply, success=True, data={"agentInvoked": True})
    elif kind == "clear_queue":
        send(**reply, success=True, data={})
    elif kind == "abort":
        if case == "too-late":
            send(type="agent_end", messages=[])
            send(**reply, success=False, error="already finished")
        else:
            send(**reply, success=True, data={})
            send(type="agent_end", messages=[])
    else:
        raise ValueError("unexpected RPC")
