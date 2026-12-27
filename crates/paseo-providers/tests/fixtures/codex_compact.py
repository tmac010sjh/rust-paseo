"""Offline app-server. Keep the pipe open until the session owner shuts down."""
import json
import os
import signal
import sys
import time
from pathlib import Path

Path("pid").write_text(str(os.getpid()), encoding="ascii")


def emit(frame):
    print(json.dumps(frame), flush=True)


def notify(method, thread="thread", **fields):
    emit({"method": method, "params": {"threadId": thread, **fields}})


def elicit(rpc, turn, thread="thread"):
    emit({"method": "mcpServer/elicitation/request", "id": rpc, "params": {
        "threadId": thread, "turnId": turn, "mode": "form", "serverName": "offline",
        "message": "Proceed?", "requestedSchema": {"required": []},
    }})


with open("wire.jsonl", "w", encoding="utf8") as wire:
    for line in sys.stdin:
        req = json.loads(line)
        print(line.rstrip(), file=wire, flush=True)
        if os.environ["MOCK_SCENARIO"] == "forms" and "result" in req:
            if req["id"] == "-7":
                notify("turn/completed", turn={"id": "old", "status": "completed"})
            continue
        method = req["method"]
        if method == "initialized":
            continue
        rpc = req["id"]
        if method == "initialize":
            emit({"id": rpc, "result": {"userAgent": "offline/1"}})
        elif method == "thread/start":
            if os.environ["MOCK_SCENARIO"] == "closed-input":
                def terminate(signum, frame):
                    with open("signals", "a", encoding="ascii") as events:
                        print("TERM", file=events)
                    if Path("signals").read_text().count("TERM") == 2:
                        sys.exit(21)

                signal.signal(signal.SIGTERM, terminate)
                signal.alarm(15)
                os.close(0)
                emit({"id": rpc, "result": {"thread": {"id": "thread"}, "cwd": os.getcwd()}})
                while True:
                    signal.pause()
            emit({"id": rpc, "result": {"thread": {"id": "thread"}, "cwd": os.getcwd()}})
        elif method == "turn/start":
            if os.environ["MOCK_SCENARIO"] == "reject-start":
                emit({"id": rpc, "error": {"code": 429, "message": "offline quota"}})
                continue
            if os.environ["MOCK_SCENARIO"] == "failed-turn":
                if req["params"]["input"][0]["text"] == "first":
                    notify("turn/completed", thread="other", turn={"id": "old", "status": "completed"})
                    emit({"id": rpc, "result": {"turn": {"id": "old"}}})
                    notify("turn/completed", turn={"id": "old", "status": "failed",
                                                   "error": {"message": "offline failure"}})
                else:
                    emit({"id": rpc, "result": {"turn": {"id": "new"}}})
                    notify("turn/completed", turn={"id": "old", "status": "failed"})
                    notify("turn/completed", turn={"id": "new", "status": "completed"})
                continue
            if os.environ["MOCK_SCENARIO"] == "forms":
                elicit(-7, None)
                elicit("-7", "")
            emit({"id": rpc, "result": {"turn": {"id": "old"}}})
            if os.environ["MOCK_SCENARIO"] == "forms":
                elicit(-7, None)  # Duplicate request while both typed IDs are live.
                elicit(8, None, "foreign")
                elicit(9, "retired")
                notify("serverRequest/resolved", thread="foreign", requestId="-7")
                notify("serverRequest/resolved", requestId=-7)
                notify("serverRequest/resolved", requestId=-7)
        elif method == "thread/read" and os.environ["MOCK_SCENARIO"] == "exit-history":
            os._exit(29)
        elif method == "thread/read" and os.environ["MOCK_SCENARIO"] == "hold":
            Path("received").touch()
            # No answer. The session owner must reclaim this peer.
        elif method == "turn/steer" and os.environ["MOCK_SCENARIO"] == "hold":
            Path("received").touch()
            deadline = time.monotonic() + 10
            while not Path("answer").exists():
                if time.monotonic() > deadline:
                    raise TimeoutError("no answer release")
                time.sleep(0.005)
            emit({"id": rpc, "result": {"turnId": "old"}})
            notify("turn/completed", turn={"id": "old", "status": "completed"})
        elif method == "turn/steer" and os.environ["MOCK_SCENARIO"] == "late-answer":
            notify("turn/completed", turn={"id": "old", "status": "completed"})
            emit({"id": rpc, "result": {"turnId": "old"}})
        elif method == "turn/steer":
            emit({"id": rpc, "error": {"code": -3, "message": "rejected steer"}})
            notify("turn/completed", turn={"id": "old", "status": "completed"})
        elif method == "thread/compact/start":
            if os.environ["MOCK_SCENARIO"] == "reject":
                emit({"id": rpc, "error": {"code": -9, "message": "cannot compact"}})
                continue
            emit({"id": rpc, "result": {}})
            notify("turn/started", thread="other", turn={"id": "wrong"})
            notify("turn/started", turn={"id": "old"})
            notify("turn/started", turn={"id": ""})
            notify("item/agentMessage/delta", turnId="old", delta="stale")
            notify("item/agentMessage/delta", turnId="current", delta="before")
            notify("turn/started", turn={"id": "current"})
            notify("turn/started", turn={"id": "duplicate"})
            notify("item/agentMessage/delta", turnId="current", delta="after")
            notify("turn/completed", turn={"id": "current", "status": "completed"})
        else:
            raise AssertionError(method)
