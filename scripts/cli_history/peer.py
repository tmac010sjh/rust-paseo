#!/usr/bin/python3 -I
"""Deterministic offline pi RPC peer, installed only in the verifier's PATH."""
import json
from pathlib import Path
import sys
import uuid


def emit(**frame):
    print(json.dumps(frame), flush=True)


def respond(prompt):
    prefix, number = prompt.split()
    if prefix != "turn" or not number.isdecimal():
        raise ValueError("unexpected fixture prompt")
    messages = []
    for part in range(1, 9):
        # Distinct message IDs, including a pair straddling the CLI's 200-item cut.
        text = "重复回复" if part in (6, 7) else f"reply {number}.{part}"
        message = {"role": "assistant", "responseId": f"offline-{number}-{part}", "content": []}
        emit(type="message_start", message=message)
        emit(type="message_update", assistantMessageEvent={"type": "text_delta", "delta": text})
        message.update(content=[{"type": "text", "text": text}], stopReason="stop")
        emit(type="message_end", message=message)
        messages.append(message)
    emit(type="agent_end", willRetry=False, messages=messages)
    emit(type="agent_settled")


def main():
    root = Path(__file__).resolve().parents[1]
    session = Path(sys.argv[sys.argv.index("--session") + 1])
    if not session.resolve().is_relative_to(root) or session.is_symlink():
        raise ValueError("non-fixture session")
    if not session.exists() or not session.stat().st_size:
        session.write_text(json.dumps({"type": "session", "version": 3, "id": str(uuid.uuid4()),
                                       "cwd": str(Path.cwd())}) + "\n")
    with session.open() as stream:
        session_id = json.loads(stream.readline())["id"]
    for line in sys.stdin:
        request = json.loads(line)
        kind = request["type"]
        data = {}
        if kind == "get_state":
            data = {"sessionId": session_id, "model": {"provider": "offline", "id": "history"}}
        elif kind == "prompt":
            data = {"agentInvoked": True}
        emit(type="response", command=kind, id=request["id"], success=True, data=data)
        if kind == "prompt":
            respond(request["message"])


if __name__ == "__main__":
    main()
