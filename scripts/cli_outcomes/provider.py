#!/usr/bin/python3 -I
"""Offline pi RPC process. Only installed in the verifier's private PATH."""

import json
import sys
import uuid
from pathlib import Path


def emit(**frame):
    print(json.dumps(frame), flush=True)


def turn(text, session_id):
    scenario = text.splitlines()[0]
    correction = "Previous response was invalid with validation errors:" in text
    with Path("turns.jsonl").open("a") as log:
        print(json.dumps({"case": scenario, "session": session_id, "correction": correction,
                          "schema": "You must respond with JSON only" in text}), file=log)

    emit(type="message_start", message={"role": "assistant", "content": []})
    messages = []
    if scenario == "timeout":
        return  # The real daemon must expire the wait, not the test harness.
    if scenario in ("provider-error", "plain-error"):
        failure = {"role": "assistant", "content": [], "stopReason": "error",
                   "errorMessage": "offline HTTP 403: fixture denied"}
        emit(type="message_end", message=failure)
        messages.append(failure)
    else:
        valid = '{"ok":true,"count":2}'
        invalid = '{"ok":true,"count":0}'
        response = {
            "valid": valid,
            "fenced": f"ignore this prefix\n```json\n{valid}\n```\nignore this suffix",
            "retry": valid if correction else invalid,
            "mismatch": invalid,
            "malformed": "fixture text without JSON",
            "empty": "",
        }[scenario]
        if response:
            emit(type="message_update", assistantMessageEvent={"type": "text_delta", "delta": response})
    emit(type="agent_end", willRetry=False, messages=messages)
    emit(type="agent_settled")


def main():
    session = Path(sys.argv[sys.argv.index("--session") + 1])
    if session.exists() and session.stat().st_size:
        session_id = json.loads(session.read_text().splitlines()[0])["id"]
    else:
        session_id = str(uuid.uuid4())
        session.write_text(json.dumps({"type": "session", "version": 3, "id": session_id,
                                       "cwd": str(Path.cwd())}) + "\n")
    for line in sys.stdin:
        request = json.loads(line)
        kind = request["type"]
        data = {}
        if kind == "get_state":
            data = {"sessionId": session_id, "model": {"provider": "offline", "id": "fixture"}}
        elif kind == "prompt":
            data = {"agentInvoked": True}
        emit(type="response", command=kind, id=request["id"], success=True, data=data)
        if kind == "prompt":
            turn(request["message"], session_id)
        elif kind == "abort":
            emit(type="agent_end", willRetry=False, messages=[{"role": "assistant", "stopReason": "aborted"}])
            emit(type="agent_settled")


if __name__ == "__main__":
    main()
