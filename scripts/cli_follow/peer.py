#!/usr/bin/python3 -I
"""Private Pi RPC fixture: one independently identified echo per prompt."""
import json
from pathlib import Path
import sys
import time
import uuid


def emit(**frame):
    print(json.dumps(frame), flush=True)


def echo(root, text):
    if text == "pause":
        # Keep this turn active until the verifier has reaped the interrupted CLI.
        (root / "paused").touch()
        deadline = time.monotonic() + 20
        while not (root / "resume").exists():
            if time.monotonic() >= deadline:
                raise TimeoutError
            time.sleep(0.01)
    message = {"role": "assistant", "responseId": f"echo-{uuid.uuid4()}", "content": []}
    emit(type="message_start", message=message)
    emit(type="message_update", assistantMessageEvent={"type": "text_delta", "delta": text})
    message.update(content=[{"type": "text", "text": text}], stopReason="stop")
    emit(type="message_end", message=message)
    emit(type="agent_end", messages=[message], willRetry=False)
    emit(type="agent_settled")


def main():
    root = Path(__file__).resolve().parents[1]
    session = Path(sys.argv[sys.argv.index("--session") + 1])
    if session.is_symlink() or not session.resolve().is_relative_to(root):
        raise ValueError("non-fixture session")
    if not session.exists() or not session.stat().st_size:
        session.write_text(json.dumps({"type": "session", "id": str(uuid.uuid4()),
                                       "version": 3, "cwd": str(Path.cwd())}) + "\n")
    with session.open() as stream:
        session_id = json.loads(stream.readline())["id"]
    for line in sys.stdin:
        request = json.loads(line)
        kind = request["type"]
        data = {}
        if kind == "get_state":
            data = {"sessionId": session_id, "model": {"provider": "offline", "id": "echo"}}
        elif kind == "prompt":
            data = {"agentInvoked": True}
        emit(type="response", command=kind, id=request["id"], success=True, data=data)
        if kind == "prompt":
            echo(root, request["message"])


if __name__ == "__main__":
    main()
