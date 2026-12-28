#!/usr/bin/python3
"""Offline process peer for daemon integration. No credential reads or network I/O."""
import json
import os
import signal
import subprocess
import sys
import time
import uuid
from pathlib import Path

provider = Path(sys.argv[0]).name.split("-")[0]
native = provider + "-offline-session"
log_path = os.environ.get("DAEMON_PEER_LOG")


def log(kind, **fields):
    if log_path is None:
        return
    data = {"kind": kind, "provider": provider, **fields}
    fd = os.open(log_path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
    try:
        os.write(fd, (json.dumps(data) + "\n").encode())
    finally:
        os.close(fd)


def emit(value):
    print(json.dumps(value, ensure_ascii=False), flush=True)


def descendant():
    child = subprocess.Popen([sys.executable, "-c", "import signal,time;signal.signal(signal.SIGTERM,signal.SIG_IGN);time.sleep(3600)"])
    log("descendant", pid=child.pid)


def pi_reply(message, data):
    emit({"type": "response", "id": message["id"], "command": message["type"], "success": True, "data": data})


def inject_failure(text, turn_id=None):
    """Deterministic faults; dummy secrets must never reach daemon diagnostics."""
    if text == "diagnostic:exit":
        print("Authorization: Bearer fixture-credential-do-not-store", file=sys.stderr, flush=True)
        os._exit(23)
    if text == "diagnostic:protocol":
        print('{"fixture-credential-do-not-store": invalid-json}', flush=True)
        return True
    if text == "diagnostic:rate-limit":
        error = "HTTP 429 rate limit; Authorization: Bearer fixture-credential-do-not-store; token=fixture-cookie-do-not-store"
        if provider == "pi":
            emit({"type": "agent_end", "messages": [{"role": "assistant", "stopReason": "error", "errorMessage": error, "content": []}]})
        elif provider == "claude":
            emit({"type": "result", "subtype": "error_during_execution", "is_error": True, "session_id": native, "errors": [error]})
        elif provider == "codex":
            emit({"method": "turn/completed", "params": {"threadId": native, "turnId": turn_id, "turn": {"id": turn_id, "status": "failed", "error": {"message": error}}}})
        return True
    return False


def wait_gate(text):
    if text.startswith("wait-gate:"):
        gate = Path(text.split(":", 1)[1])
        deadline = time.monotonic() + 10.0
        while not gate.exists() and time.monotonic() < deadline:
            time.sleep(0.01)


session_file = Path(sys.argv[sys.argv.index('--session') + 1]) if provider == 'pi' and '--session' in sys.argv else None
if session_file:
    if session_file.exists() and session_file.stat().st_size:
        native = json.loads(session_file.read_text().splitlines()[0])['id']
    else:
        native = str(uuid.uuid4())
        session_file.write_text(json.dumps({'type': 'session', 'version': 3, 'id': native, 'cwd': os.getcwd()}) + '\n')
log("spawn", pid=os.getpid(), home=os.environ["HOME"], cwd=os.getcwd(), session_file=str(session_file) if session_file else None)
turn = None
ordinal = 0
pending_perm = None
pending_question = None
reject_once = False
async_answer = "Answers to your questions:\n\nWhich offline async color?\nBlue"
for line in sys.stdin:
    message = json.loads(line)
    kind = message.get("type") if provider != "codex" else message.get("method")
    if provider == "pi":
        if kind == "get_state":
            pi_reply(message, {"sessionId": native, "model": {"provider": "offline", "id": "fixture"}, "thinkingLevel": "off"})
        elif kind == "prompt":
            text = message["message"]
            log("prompt", text=text, session_file=str(session_file) if session_file else None)
            if session_file:
                previous = session_file.read_text()
                with session_file.open('a') as stored:
                    stored.write(json.dumps({'type': 'message', 'message': {'role': 'user', 'content': text}}) + '\n')
                if text == 'history':
                    text = previous
            pi_reply(message, {"agentInvoked": True})
            if inject_failure(text):
                continue
            if text.startswith("tool-output:"):
                _, size, name, gate = text.split(":", 3)
                size = int(size)
                pattern = "界🙂"
                output = pattern * (size // len(pattern.encode())) + "x" * (size % len(pattern.encode()))
                args = {"path": "/offline-fixture"} if name == "read" else {"command": "offline"}
                result = {"content": [{"type": "text", "text": output}]}
                emit({"type": "tool_execution_start", "toolCallId": "large-call", "toolName": name, "args": args})
                emit({"type": "tool_execution_update", "toolCallId": "large-call", "partialResult": result})
                emit({"type": "tool_execution_end", "toolCallId": "large-call", "toolName": name, "result": result, "isError": False})
                wait_gate("wait-gate:" + gate)
                emit({"type": "message_update", "assistantMessageEvent": {"type": "text_delta", "delta": "continued after large tool output"}})
                emit({"type": "agent_end", "willRetry": False, "messages": []})
                emit({"type": "agent_settled"})
                continue
            if text == "oversized-stream":
                emit({"type": "message_update", "assistantMessageEvent": {"type": "text_delta", "delta": "x" * (2 * 1024 * 1024)}})
                emit({"type": "agent_end", "willRetry": False, "messages": []})
                emit({"type": "agent_settled"})
                continue
            if text == "provider-failure":
                failure = {"role": "assistant", "stopReason": "error", "errorMessage": "offline pi failure detail"}
                emit({"type": "message_end", "message": failure})
                emit({"type": "agent_end", "willRetry": False, "messages": [failure]})
                emit({"type": "agent_settled"})
                continue
            emit({"type": "message_start", "message": {"role": "assistant", "content": []}})
            emit({"type": "message_update", "assistantMessageEvent": {"type": "text_delta", "delta": "ready" if text == "hang" else text}})
            if text == "hang":
                descendant()
            elif text == "active-long":
                # Keep emitting real provider timeline activity for longer than
                # the daemon's injected idle deadline; this is intentionally a
                # process-level regression, not only a deadline-helper test.
                for index in range(6):
                    time.sleep(0.1)
                    emit({"type": "message_update", "assistantMessageEvent": {"type": "text_delta", "delta": f"active-{index}"}})
                emit({"type": "agent_end", "willRetry": False, "messages": []})
                emit({"type": "agent_settled"})
            else:
                wait_gate(text)
                emit({"type": "agent_end", "willRetry": False, "messages": []})
                emit({"type": "agent_settled"})
        elif kind == "abort":
            pi_reply(message, {})
            emit({"type": "agent_end", "willRetry": False, "messages": [{"role": "assistant", "stopReason": "aborted"}]})
            emit({"type": "agent_settled"})
        else:
            pi_reply(message, {})
    elif provider == "claude":
        if kind == "control_request":
            subtype = message["request"]["subtype"]
            emit({"type": "control_response", "response": {"subtype": "success", "request_id": message["request_id"], "response": {}}})
            if subtype == "initialize":
                emit({"type": "system", "subtype": "init", "session_id": native})
            elif subtype == "interrupt":
                emit({"type": "result", "subtype": "error_during_execution", "is_error": True, "session_id": native, "uuid": "interrupted"})
        elif kind == "control_response":
            resp = message.get("response", {})
            inner = resp.get("response", {})
            behavior = inner.get("behavior", "unknown")
            if pending_question is not None:
                rpc_id, original = pending_question
                assert resp["request_id"] == rpc_id and behavior == "allow"
                assert inner["updatedInput"] == {**original, "answers": {"Which offline color?": "Blue"}}
                pending_question = None
                out_text = "Offline Claude answer accepted"
            elif behavior == "allow":
                updated = inner.get("updatedInput") or {}
                out_text = f"perm-allow:{updated.get('command', 'orig')}"
            else:
                out_text = f"perm-deny:{inner.get('message', '')}"
            log("permission_reply", behavior=behavior, text=out_text)
            emit({"type": "stream_event", "session_id": native, "event": {"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": out_text}}})
            emit({"type": "result", "subtype": "success", "is_error": False, "session_id": native, "uuid": f"r-perm-{ordinal}", "result": out_text})
        elif kind == "user":
            ordinal += 1
            content = message["message"]["content"]
            text = content if isinstance(content, str) else content[0]["text"]
            log("prompt", text=text)
            # A Claude turn is admitted by message_start, not the user write.
            # Exercise runtime failures rather than first-turn startup rejection.
            if text.startswith("diagnostic:"):
                emit({"type": "stream_event", "session_id": native, "event": {"type": "message_start", "message": {"id": f"m-{ordinal}"}}})
            if inject_failure(text):
                continue
            if text == "provider-failure":
                emit({"type": "stream_event", "session_id": native, "event": {"type": "message_start", "message": {"id": f"m-{ordinal}"}}})
                emit({"type": "result", "subtype": "error_during_execution", "is_error": True, "session_id": native, "uuid": f"r-{ordinal}", "errors": ["offline claude failure detail"]})
                continue
            emit({"type": "stream_event", "session_id": native, "event": {"type": "message_start", "message": {"id": f"m-{ordinal}"}}})
            emit({"type": "stream_event", "session_id": native, "event": {"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}}})
            if text == "question-claude":
                rpc_id = f"claude-ask-{ordinal}"
                original = {"questions": [{"header": "Color", "question": "Which offline color?", "multiSelect": False,
                                           "options": [{"label": "Red", "description": "Warm"}, {"label": "Blue", "description": "Cool"}]}]}
                pending_question = (rpc_id, original)
                emit({"type": "control_request", "request_id": rpc_id, "request": {
                    "subtype": "can_use_tool", "tool_name": "AskUserQuestion", "tool_use_id": f"tu-{ordinal}", "input": original}})
            elif text == "perm-request":
                emit({
                    "type": "control_request",
                    "request_id": f"claude-perm-{ordinal}",
                    "request": {
                        "subtype": "can_use_tool",
                        "tool_name": "Bash",
                        "tool_use_id": f"tu-{ordinal}",
                        "input": {"command": "echo ok"},
                    },
                })
            else:
                emit({"type": "stream_event", "session_id": native, "event": {"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "ready" if text == "hang" else text}}})
                if text == "hang":
                    descendant()
                elif text == "eof":
                    # Exit after provider activity but before a terminal event;
                    # the daemon must observe stdout EOF rather than idle out.
                    sys.exit(0)
                elif text == "active-long":
                    # Exercise the real Claude event stream: activity must keep
                    # extending the daemon deadline past the injected threshold.
                    for index in range(6):
                        time.sleep(0.1)
                        emit({"type": "stream_event", "session_id": native, "event": {"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": f"active-{index}"}}})
                    emit({"type": "result", "subtype": "success", "is_error": False, "session_id": native, "uuid": f"r-{ordinal}", "result": text})
                else:
                    wait_gate(text)
                    emit({"type": "result", "subtype": "success", "is_error": False, "session_id": native, "uuid": f"r-{ordinal}", "result": text})
    elif provider == "codex":
        if kind is None and pending_question is not None and message.get("id") == pending_question[0]:
            rpc_id, expected = pending_question
            assert message == {"id": rpc_id, "result": expected}, "invalid question reply"
            pending_question = None
            outcome = {"question-multi": "Offline multi-select accepted", "question-elicitation": "Offline approval accepted",
                       "question-deny": "Offline question dismissed"}.get(text, "Offline answer accepted")
            emit({"method": "item/agentMessage/delta", "params": {"threadId": native, "turnId": turn, "itemId": f"answered-{ordinal}", "delta": outcome}})
            emit({"method": "turn/completed", "params": {"threadId": native, "turnId": turn, "turn": {"id": turn, "status": "completed"}}})
        elif kind is None and "result" in message and pending_perm is not None:
            decision = message["result"].get("decision", "unknown")
            out_text = f"codex-perm:{decision}"
            log("permission_reply", decision=decision, text=out_text)
            pending_perm = None
            emit({"method": "item/agentMessage/delta", "params": {"threadId": native, "turnId": turn, "itemId": "m-perm", "delta": out_text}})
            emit({"method": "turn/completed", "params": {"threadId": native, "turnId": turn, "turn": {"id": turn, "status": "completed"}}})
        elif kind == "initialize":
            emit({"id": message["id"], "result": {"userAgent": "offline-peer"}})
        elif kind in ("thread/start", "thread/resume"):
            emit({"id": message["id"], "result": {"thread": {"id": native, "turns": []}, "cwd": os.getcwd()}})
        elif kind == "turn/start":
            ordinal += 1
            turn = f"native-turn-{ordinal}"
            text = message["params"]["input"][0]["text"]
            log("prompt", text=text)
            emit({"id": message["id"], "result": {"turn": {"id": turn, "status": "inProgress", "items": []}}})
            if inject_failure(text, turn):
                continue
            if text == "provider-failure":
                emit({"method": "turn/completed", "params": {"threadId": native, "turnId": turn, "turn": {"id": turn, "status": "failed", "error": {"message": "offline codex failure detail"}}}})
                continue
            if text in ("question", "question-legacy", "question-elicitation", "question-deny", "question-multi"):
                rpc_id = f"ask-{ordinal}"
                params = {"threadId": native, "turnId": turn, "itemId": rpc_id}
                if text == "question-elicitation":
                    method = "mcpServer/elicitation/request"
                    params.update({"serverName": "offline", "mode": "form", "message": "Proceed?", "requestedSchema": {"type": "object", "properties": {}}})
                    expected = {"action": "accept", "content": {}, "_meta": None}
                else:
                    method = "item/tool/requestUserInput" if text == "question" else "tool/requestUserInput"
                    params["questions"] = [
                        {"id": "choice", "header": "Color", "question": "Which offline color?", "options": [{"label": "Red", "description": "Warm"}, {"label": "Blue", "description": "Cool"}]},
                        {"id": "note", "header": "Note", "question": "Add an offline note", "isOther": True, "isSecret": True, "options": []},
                    ]
                    expected = {"answers": {"choice": {"answers": ["Blue"]}, "note": {"answers": ["synthetic note"]}}}
                    if text == "question-deny":
                        expected = {"answers": {}}
                    elif text == "question-multi":
                        params["questions"] = params["questions"][:1]
                        params["questions"][0].update({"multiSelect": True, "question": "Choose both colors"})
                        expected = {"answers": {"choice": {"answers": ["Red", "Blue"]}}}
                pending_question = (rpc_id, expected)
                emit({"id": rpc_id, "method": method, "params": params})
            elif text in ("question-async", "question-async-active", "question-async-retry"):
                reject_once = text == "question-async-retry"
                emit({"method": "item/completed", "params": {"threadId": native, "turnId": turn, "item": {"type": "agentMessage", "id": f"async-{ordinal}", "delivery": "async", "questions": [{"title": "Which offline async color?", "options": ["Red", "Blue"]}]}}})
                if text == "question-async":
                    emit({"method": "turn/completed", "params": {"threadId": native, "turnId": turn, "turn": {"id": turn, "status": "completed"}}})
            elif text.startswith("Answers to your questions:"):
                assert text == async_answer
                emit({"method": "item/agentMessage/delta", "params": {"threadId": native, "turnId": turn, "itemId": "async-answered", "delta": "Offline async answer accepted"}})
                emit({"method": "turn/completed", "params": {"threadId": native, "turnId": turn, "turn": {"id": turn, "status": "completed"}}})
            elif text == "await-human-steer":
                emit({"method": "item/agentMessage/delta", "params": {"threadId": native, "turnId": turn, "itemId": "initial", "delta": "waiting for input"}})
            elif text == "perm-request":
                pending_perm = 77 + ordinal
                emit({
                    "id": pending_perm,
                    "method": "item/commandExecution/requestApproval",
                    "params": {"threadId": native, "turnId": turn, "itemId": f"cmd-{ordinal}", "command": "echo hi"},
                })
            else:
                emit({"method": "item/agentMessage/delta", "params": {"threadId": native, "turnId": turn, "itemId": "m", "delta": "ready" if text == "hang" else text}})
                if text == "hang":
                    descendant()
                else:
                    wait_gate(text)
                    emit({"method": "turn/completed", "params": {"threadId": native, "turnId": turn, "turn": {"id": turn, "status": "completed"}}})
        elif kind == "turn/steer":
            assert message["params"]["expectedTurnId"] == turn
            if text == "await-human-steer":
                assert message["params"]["threadId"] == native
                log("steer", pid=os.getpid(), turn=turn, text=message["params"]["input"][0]["text"])
            else:
                assert message["params"]["input"][0]["text"] == async_answer
            if reject_once:
                reject_once = False
                emit({"id": message["id"], "result": {"turnId": "different"}})
                continue
            emit({"id": message["id"], "result": {"turnId": turn}})
            emit({"method": "item/agentMessage/delta", "params": {"threadId": native, "turnId": turn, "itemId": "steered", "delta": "Offline steer accepted"}})
            emit({"method": "turn/completed", "params": {"threadId": native, "turnId": turn, "turn": {"id": turn, "status": "completed"}}})
        elif kind == "turn/interrupt":
            emit({"id": message["id"], "result": {}})
            emit({"method": "turn/completed", "params": {"threadId": native, "turnId": turn, "turn": {"id": turn, "status": "interrupted"}}})
