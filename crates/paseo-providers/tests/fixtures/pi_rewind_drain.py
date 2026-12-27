#!/usr/bin/python3
"""Acknowledge navigation, then wait for the caller to release the result."""
import base64
import json
from pathlib import Path
import sys
import time


def read_command():
    command = json.loads(sys.stdin.readline())
    print(command["type"], command["id"], file=log, flush=True)
    return command


with open("received", "w", encoding="utf8") as log:
    launch = read_command()
    assert launch["type"] == "get_state"
    print(json.dumps(dict(type="response", id=launch["id"], success=True,
                          data={"sessionId": "offline"})), flush=True)
    frame = read_command()
    command, payload = frame["message"].split(" ")
    assert command == "/paseo_rewind"
    decoded = json.loads(base64.urlsafe_b64decode(payload + "==="))
    assert decoded == {"requestId": frame["id"], "targetId": "sent"}
    print(json.dumps(dict(type="response", id=frame["id"], success=True)), flush=True)
    stage = Path("stage")
    stage.write_text(sys.argv[sys.argv.index("--extension") + 1], encoding="utf8")
    stage.rename("pending")
    while not Path("release").exists():
        time.sleep(0.005)
    result = dict(requestId=frame["id"], ok=True, cut={"kind": "unrecognized"})
    print(json.dumps(dict(type="extension_ui_request", method="notify",
                          message="paseo_rewind_result " + json.dumps(result))), flush=True)
    for line in sys.stdin:
        extra = json.loads(line)
        print(extra["type"], extra["id"], file=log, flush=True)
