#!/usr/bin/python3
"""Offline Pi/Codex peer: prepare a valid open reply but do not publish it yet."""
import json
import os
from pathlib import Path
import signal
import sys

signal.alarm(10)
for line in sys.stdin:
    req = json.loads(line)
    if req.get("method") == "initialize":
        print(json.dumps({"id": req["id"], "result": {}}), flush=True)
        continue
    if req.get("method") == "initialized":
        continue
    if req.get("type") == "control_request":
        assert req["request"]["subtype"] == "initialize"
        print(json.dumps(dict(type="system", subtype="init", session_id="early")), flush=True)
        reply = dict(type="control_response", response=dict(subtype="success", request_id=req["request_id"]))
    elif req.get("type") == "get_state":
        assert req["id"] == "open-state"
        reply = dict(type="response", id=req["id"], success=True,
                     data=dict(sessionId="should-not-leak"))
    else:
        assert req["method"] == "thread/start"
        reply = dict(id=req["id"], result=dict(thread=dict(id="should-not-leak")))
    frame = json.dumps(reply).encode() + b"\n"
    leader = os.getpid()
    if Path("late").exists():
        # Block before fork so even an unscheduled holder gets the group's
        # TERM from the actor *after* it has collected the leader's status.
        sig = int(Path("late").read_text())
        term = {signal.SIGTERM}
        mask = signal.pthread_sigmask(signal.SIG_BLOCK, term)
        holder = os.fork()
        if holder:
            Path("pids").write_text(f"{leader} {holder}")
            signal.pthread_sigmask(signal.SIG_SETMASK, mask)
            os.kill(leader, sig)
            raise AssertionError("leader survived")
        assert signal.sigtimedwait(term, 5)
        assert not Path(f"/proc/{leader}").exists()
        os.write(1, frame)
        break
    Path("reply").write_bytes(frame)
    Path("pid.tmp").write_text(str(leader))
    os.rename("pid.tmp", "pid")
    signal.pause()
