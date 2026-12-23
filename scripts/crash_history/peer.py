#!/usr/bin/python3 -I
"""Offline pi RPC. The interrupted prompt never gets a terminal event."""
import json
from pathlib import Path
import sys
import time
import uuid


ROOT = Path(__file__).resolve().parents[1]


def emit(**frame):
    print(json.dumps(frame), flush=True)


def respond(prompt):
    label, number = prompt.split()
    if label != "round" or number not in {f"{n:02}" for n in range(1, 8)}:
        raise ValueError("unexpected prompt")
    # Record actual invocations, including an accidental replay on restart.
    with (ROOT / "prompts").open("a") as audit:
        print(number, file=audit)
    interrupted = number == "06"
    messages = []
    replies = 17 if interrupted else 41
    for part in range(1, replies + 1):
        if interrupted and part == 14:
            deadline = time.monotonic() + 15
            while not (ROOT / "release").exists():
                if time.monotonic() >= deadline:
                    raise TimeoutError("gate not released")
                time.sleep(0.01)
        text = f"answer {number}.{part:02}"
        message = {"role": "assistant", "responseId": f"r{number}-{part}", "content": []}
        emit(type="message_start", message=message)
        emit(type="message_update", assistantMessageEvent={"type": "text_delta", "delta": text})
        message.update(content=[{"type": "text", "text": text}], stopReason="stop")
        emit(type="message_end", message=message)
        messages.append(message)
    if interrupted:
        # Publish only after all four additional writes have flushed to the pipe.
        receipt = ROOT / "sent.tmp"
        receipt.write_text(json.dumps([m["content"][0]["text"] for m in messages]))
        receipt.rename(ROOT / "sent")
        return
    emit(type="agent_end", willRetry=False, messages=messages)
    emit(type="agent_settled")


def main():
    if "--version" in sys.argv:
        print("0.0.0")
        return
    path = Path(sys.argv[sys.argv.index("--session") + 1])
    if not path.resolve().is_relative_to(ROOT) or path.is_symlink():
        raise ValueError("non-fixture session")
    if not path.exists() or not path.stat().st_size:
        path.write_text(json.dumps({"type": "session", "version": 3, "id": str(uuid.uuid4()),
                                    "cwd": str(Path.cwd())}) + "\n")
    with path.open() as stream:
        session_id = json.loads(stream.readline())["id"]
    for line in sys.stdin:
        command = json.loads(line)
        kind = command["type"]
        data = {}
        if kind == "get_state":
            data = {"sessionId": session_id, "model": {"provider": "offline", "id": "crash"}}
        elif kind == "prompt":
            data = {"agentInvoked": True}
        emit(type="response", command=kind, id=command["id"], success=True, data=data)
        if kind == "prompt":
            respond(command["message"])


if __name__ == "__main__":
    main()
