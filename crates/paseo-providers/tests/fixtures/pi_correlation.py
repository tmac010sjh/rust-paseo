#!/usr/bin/python3
"""Record command IDs and deliberately reorder Pi events and acknowledgements."""
import json
import sys


def emit(**frame):
    print(json.dumps(frame), flush=True)


def notify(message, method="notify"):
    emit(type="extension_ui_request", method=method, message=message)


def reply(identifier, success=True, **data):
    emit(type="response", id=identifier, success=success, data=data)


with open("received", "w", encoding="utf8") as log:
    for line in sys.stdin:
        frame = json.loads(line)
        if "id" not in frame:
            break
        rpc = frame["id"]
        print(frame["type"], rpc, file=log, flush=True)
        if frame["type"] == "get_state":
            emit(type="session")
            reply("unrelated", False)
            reply(rpc, sessionId="offline", thinkingLevel="low")
            continue
        text = frame["message"]
        if text.startswith("/paseo_rewind "):
            reply("unrelated", False)
            notify("paseo_rewind_result {", "select")
            notify("paseo_submitted_user_entry {}")
            notify('paseo_rewind_result {"requestId":"old","ok":false}')
            reply(rpc)
            notify("paseo_rewind_result " + json.dumps({
                "requestId": rpc, "ok": True, "cut": {"kind": "at_target"}
            }))
        elif text == "reject":
            reply("stale", False)
            emit(type="thinking_level_changed", level="high")
            reply(rpc, False)
        elif text == "early":
            previous = rpc
            emit(type="agent_end", messages=[])
        elif text == "next":
            reply(previous, False)
            emit(type="response", success=False)
            reply("stale", False)
            notify("other")
            notify("paseo_submitted_user_entry {", "input")
            reply(rpc, agentInvoked=False)
        else:
            raise AssertionError("unexpected prompt")
