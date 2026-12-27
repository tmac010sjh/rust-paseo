#!/usr/bin/python3
"""Strict offline provider peer. It never loads credentials or opens a socket."""
import json
import os
import signal
import subprocess
import sys
import time

KIND = os.environ["MOCK_PROVIDER"]
SCENARIO = os.environ.get("MOCK_SCENARIO", "normal")
MODE = os.environ.get("MOCK_MODE", "default")
SESSION = "claude-native" if KIND == "claude" else "codex-native"
if KIND == "claude" and "--session-id" in sys.argv:
    SESSION = sys.argv[sys.argv.index("--session-id") + 1]
    if SCENARIO == "fresh_mismatch":
        SESSION = "00000000-0000-4000-8000-000000000099"


def emit(value):
    # Split a multibyte UTF-8 sequence across writes, mix CRLF and LF.
    encoded = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    # The installed Claude SDK treats raw U+2028 as a line break; escaped JSON is
    # semantically identical and accepted by both implementations. Codex keeps raw.
    if KIND == "claude":
        encoded = encoded.replace("\u2028", "\\u2028").replace("\u2029", "\\u2029")
    data = (encoded + "\r\n").encode()
    split = data.find("🌏".encode()) + 1
    if split <= 0:
        split = min(7, len(data))
    os.write(1, data[:split])
    os.write(1, data[split:])


def read():
    line = sys.stdin.buffer.readline()
    if not line:
        sys.exit(0)
    value = json.loads(line)
    with open("wire.jsonl", "a", encoding="utf-8") as log:
        log.write(json.dumps(value, ensure_ascii=False) + "\n")
    return value


def wait():
    while True:
        time.sleep(0.05)


def stall_stdin():
    if SCENARIO == "no_stdin":
        # Acknowledge that the large command reached the pipe before stalling.
        # This avoids charging adapter-side encoding/scheduling to close().
        assert len(sys.stdin.buffer.read(32)) == 32
        with open("stdin-stalled", "w") as marker:
            marker.write("prefix read; remaining frame deliberately unread")
        wait()


def end_at(phase):
    if SCENARIO == f"{phase}_eof":
        os.close(1)
        wait()
    if SCENARIO == f"{phase}_exit":
        sys.exit(0)
    if SCENARIO == f"{phase}_crash":
        sys.exit(7)


assert os.environ["HOME"] == os.getcwd(), "test HOME must be isolated"
assert os.environ["CODEX_HOME"] == os.getcwd()
with open("argv.json", "w") as log:
    json.dump(sys.argv[1:], log)
with open("pid", "w") as log:
    log.write(str(os.getpid()))

if SCENARIO == "silent_descendant":
    child = subprocess.Popen([sys.executable, "-c", "import signal,time;signal.signal(signal.SIGTERM,signal.SIG_IGN);time.sleep(60)"])
    with open("descendant", "w") as log:
        log.write(str(child.pid))
    def ignore_term(_signal, _frame):
        with open("term", "w") as marker:
            marker.write("cleanup started")
    signal.signal(signal.SIGTERM, ignore_term)
if SCENARIO in ("silent", "silent_descendant"):
    wait()
if SCENARIO == "malformed":
    os.write(1, b"not JSON\n")
    wait()
if SCENARIO == "partial":
    os.write(1, b'{"incomplete":')
    sys.exit(0)
if SCENARIO == "oversize":
    os.write(1, b"x" * 8192 + b"\n")
    wait()
if SCENARIO == "early_exit":
    sys.exit(7)
if SCENARIO == "eof":
    sys.exit(0)
if SCENARIO == "descendant":
    child = subprocess.Popen([sys.executable, "-c", "import signal,time;signal.signal(signal.SIGTERM,signal.SIG_IGN);time.sleep(60)"])
    with open("descendant", "w") as log:
        log.write(str(child.pid))
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
if SCENARIO == "stderr":
    os.write(2, b"e" * (2 * 1024 * 1024))

if KIND == "claude":
    args = sys.argv[1:]
    assert args[args.index("--input-format") + 1] == "stream-json"
    assert args[args.index("--output-format") + 1] == "stream-json"
    assert "--include-partial-messages" in args
    assert "--permission-prompt-tool=stdio" in args
    mode_arg = next((arg.split("=", 1)[1] for arg in args if arg.startswith("--permission-mode=")), None)
    assert (mode_arg or (args[args.index("--permission-mode") + 1] if "--permission-mode" in args else "default")) == MODE
    assert ("--allow-dangerously-skip-permissions" in args) == (MODE == "bypassPermissions")
    if os.environ.get("MOCK_MODEL"):
        assert args[args.index("--model") + 1] == os.environ["MOCK_MODEL"]
    if "--resume" in args:
        assert args[args.index("--resume") + 1] == SESSION
    init = read()
    assert init["type"] == "control_request" and init["request"]["subtype"] == "initialize"
    if SCENARIO == "init_error":
        emit({"type": "control_response", "response": {"subtype": "error", "request_id": init["request_id"], "error": "mock initialization rejected"}})
        wait()
    emit({"type": "control_response", "response": {"subtype": "success", "request_id": "stale", "response": {}}})
    emit({"type": "control_response", "response": {"subtype": "success", "request_id": init["request_id"], "response": {}}})
    emit({"type": "system", "subtype": "init", "session_id": SESSION})
    end_at("idle")
    stall_stdin()
    number = 0
    while True:
        user = read()
        assert user["type"] == "user" and user["message"]["role"] == "user"
        if "--resume" in args:
            assert user["session_id"] == SESSION
        number += 1
        message = f"message-{number}"
        if SCENARIO == "cancel_and_reuse" and number == 2:
            emit({"type": "control_request", "request_id": "approval",
                  "request": {"subtype": "can_use_tool", "tool_name": "Bash",
                              "tool_use_id": "tool-2", "input": {"command": "pwd"}}})
            response = read()
            assert response["type"] == "control_response"
            assert response["response"]["request_id"] == "approval"
            emit({"type": "result", "uuid": "failed", "session_id": SESSION,
                  "subtype": "error_during_execution", "is_error": True})
            continue
        if SCENARIO == "cancel_and_reuse" and number == 3:
            emit(late_result)
            emit({"type": "result", "uuid": "final", "session_id": SESSION,
                  "subtype": "success", "result": "reused"})
            continue
        def stream(event, parent=None):
            emit({"type": "stream_event", "session_id": SESSION, "parent_tool_use_id": parent, "event": event})
        stream({"type": "message_start", "message": {"id": message}})
        stream({"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}})
        stream({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "Hello 🌏\u2028\n"}})
        if SCENARIO.startswith("http_"):
            status = SCENARIO.split("_")[1]
            failed = number == 1
            emit({"type": "result", "subtype": "error_during_execution" if failed else "success",
                  "is_error": failed, "uuid": f"http-result-{number}", "session_id": SESSION,
                  "errors": [f"HTTP {status}: offline upstream detail"] if failed else [],
                  "result": "Hello 🌏\u2028\n"})
            continue
        if SCENARIO == "turn_stall":
            wait()
        if SCENARIO == "tool_incomplete":
            # A valid envelope with a missing required tool name is not an
            # executable tool declaration and must fail closed.
            emit({"type": "assistant", "session_id": SESSION, "message": {"id": message,
                  "content": [{"type": "tool_use", "id": "unfinished", "input": {"command": "pwd"}}]}})
            wait()
        end_at("running")
        if SCENARIO in ("interrupt", "ignore_interrupt", "cancel_and_reuse"):
            control = read()
            assert control["type"] == "control_request" and control["request"]["subtype"] == "interrupt"
            if SCENARIO == "ignore_interrupt":
                wait()
            emit({"type": "control_response", "response": {"subtype": "success", "request_id": control["request_id"], "response": {}}})
            if SCENARIO == "cancel_and_reuse":
                late_result = {"type": "result", "uuid": "late", "session_id": SESSION,
                               "subtype": "success", "result": "Hello 🌏\u2028\n discarded"}
                emit(late_result)
                continue
            emit({"type": "result", "subtype": "error_during_execution", "is_error": True, "uuid": f"result-{number}", "session_id": SESSION})
            continue
        stream({"type": "content_block_start", "index": 1, "content_block": {"type": "thinking", "thinking": ""}})
        stream({"type": "content_block_delta", "index": 1, "delta": {"type": "thinking_delta", "thinking": "reason"}})
        stream({"type": "content_block_delta", "index": 1, "delta": {"type": "signature_delta", "signature": "ignored"}})
        stream({"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "child output must be ignored"}}, "child-tool")
        assistant = {"type": "assistant", "session_id": SESSION, "message": {"id": message, "content": [
            {"type": "text", "text": "Hello 🌏\u2028\n done"}, {"type": "thinking", "thinking": "reason"},
            {"type": "tool_use", "id": f"tool-{number}", "name": "Bash", "input": {"command": "pwd"}}]}}
        emit(assistant)
        emit(assistant)  # duplicate final snapshots must not repeat deltas/tools
        request_id = f"permission-{number}"
        emit({"type": "control_request", "request_id": request_id, "request": {"subtype": "can_use_tool", "tool_name": "Bash", "tool_use_id": f"tool-{number}", "input": {"command": "pwd"}}})
        response = read()
        answer = response["response"]
        assert response["type"] == "control_response" and answer["request_id"] == request_id
        assert answer["subtype"] == "success" and answer["response"]["toolUseID"] == f"tool-{number}"
        if SCENARIO == "deny":
            assert answer["response"]["behavior"] == "deny" and answer["response"]["message"] == "test deny"
        else:
            assert answer["response"]["behavior"] == "allow"
            assert answer["response"]["updatedInput"] == {"command": "echo allowed"}
        result = {"type": "result", "subtype": "success", "is_error": False, "session_id": SESSION, "uuid": f"result-{number}", "result": "Hello 🌏\u2028\n done"}
        emit(result)
        emit(result)
        end_at("completed")
else:
    assert "app-server" in sys.argv[1:]
    init = read()
    assert init["method"] == "initialize" and init["params"]["capabilities"]["experimentalApi"]
    if SCENARIO == "init_error":
        emit({"id": init["id"], "error": {"code": -32000, "message": "mock initialization rejected"}})
        wait()
    emit({"id": str(init["id"]), "result": {"userAgent": "wrong typed ID"}})
    emit({"id": init["id"], "result": {"userAgent": "codex-mock/1"}})
    assert read()["method"] == "initialized"
    load = read()
    assert load["method"] in ("thread/start", "thread/resume")
    params = load["params"]
    approval, sandbox = {"auto": ("on-request", "workspace-write"), "default": ("on-request", "workspace-write"), "acceptEdits": ("on-request", "workspace-write"), "plan": ("on-request", "read-only"), "bypassPermissions": ("never", "danger-full-access")}[MODE]
    reviewer = "auto_review" if MODE == "auto" else "user"
    assert params["approvalsReviewer"] == reviewer
    assert params["cwd"] == os.getcwd() and params["approvalPolicy"] == approval and params["sandbox"] == sandbox
    if os.environ.get("MOCK_MODEL"):
        assert params["model"] == os.environ["MOCK_MODEL"]
    if load["method"] == "thread/resume":
        assert params["threadId"] == SESSION
    if SCENARIO == "resume_error":
        emit({"id": load["id"], "error": {"code": -32001, "message": "thread not found"}})
        wait()
    native = "wrong-thread" if SCENARIO == "resume_mismatch" else SESSION
    history = [{"id": "old-turn", "items": [{"type": "agentMessage", "text": "old history"}]}]
    if SCENARIO == "large_resume":
        history[0]["items"][0]["text"] = "h" * (5 * 1024 * 1024)
    emit({"id": load["id"], "result": {"thread": {"id": native, "turns": history}, "cwd": os.getcwd()}})
    end_at("idle")
    stall_stdin()
    number = 0
    while True:
        start = read()
        assert start["method"] == "turn/start"
        assert start["params"]["threadId"] == SESSION and start["params"]["input"][0]["type"] == "text"
        assert start["params"]["approvalPolicy"] == approval
        assert start["params"]["approvalsReviewer"] == reviewer
        assert start["params"]["sandboxPolicy"]["type"] == {"workspace-write": "workspaceWrite", "read-only": "readOnly", "danger-full-access": "dangerFullAccess"}[sandbox]
        number += 1
        turn = f"native-turn-{number}"
        def notice(method, extra, turn_id=turn, thread_id=SESSION):
            params = {"threadId": thread_id, "turnId": turn_id, **extra}
            if (SCENARIO in ("thread_only", "unscoped") or (SCENARIO == "mixed_context" and number % 2 == 0)) and turn_id == turn and thread_id == SESSION:
                params.pop("turnId")
                if SCENARIO == "unscoped" or (SCENARIO == "mixed_context" and number % 3 == 0):
                    params.pop("threadId")
            emit({"method": method, "params": params})
        notice("item/agentMessage/delta", {"itemId": "old", "delta": "must not replay"}, "old-turn")
        notice("item/agentMessage/delta", {"itemId": "msg", "delta": "Hello 🌏\u2028\n"})
        emit({"id": start["id"], "result": {"turn": {"id": turn, "status": "inProgress", "items": []}}})
        if SCENARIO.startswith("http_"):
            _, status, outcome = SCENARIO.split("_")
            error = f"HTTP {status}: offline upstream detail"
            for attempt in range(2):
                notice("error", {"willRetry": True, "error": {"message": error}})
            if outcome == "failed" and number == 1:
                notice("error", {"willRetry": False, "error": {"message": error}})
                # The duplicate native completion must not create a second terminal.
                notice("turn/completed", {"turn": {"id": turn, "status": "failed", "error": {"message": error}}})
            else:
                notice("turn/completed", {"turn": {"id": turn, "status": "completed"}})
            continue
        if SCENARIO == "turn_stall":
            wait()
        if SCENARIO == "tool_incomplete":
            # An unfinished Codex command item must not become a tool call.
            notice("item/started", {"item": {"type": "commandExecution", "command": "pwd"}})
            wait()
        notice("item/agentMessage/delta", {"itemId": "foreign", "delta": "foreign turn must be ignored"}, "foreign-turn")
        end_at("running")
        if SCENARIO in ("interrupt", "ignore_interrupt", "retry_crash"):
            if SCENARIO == "retry_crash":
                notice("error", {"willRetry": True, "error": {"message": "HTTP 503"}})
            control = read()
            assert control["method"] == "turn/interrupt" and control["params"] == {"threadId": SESSION, "turnId": turn}
            if SCENARIO == "retry_crash":
                # Inherit ignored TERM across exec, keeping only stderr open.
                # The runtime must reap this group even after observing stdout EOF.
                signal.signal(signal.SIGTERM, signal.SIG_IGN)
                child = subprocess.Popen(["/bin/sleep", "30"], stdin=subprocess.DEVNULL,
                                         stdout=subprocess.DEVNULL)
                with open("descendant", "w") as marker:
                    marker.write(str(child.pid))
                os.kill(os.getpid(), signal.SIGKILL)
            if SCENARIO == "ignore_interrupt":
                wait()
            emit({"id": control["id"], "result": {}})
            notice("turn/completed", {"turn": {"id": turn, "status": "interrupted"}})
            continue
        notice("item/reasoning/summaryTextDelta", {"itemId": "think", "delta": "reason"})
        tool = {"item": {"id": f"tool-{number}", "type": "commandExecution", "command": "pwd"}}
        notice("item/started", tool)
        notice("item/started", tool)
        request_id = number if SCENARIO in ("numeric_id", "mixed_context") else f"server-{number}"
        emit({"id": request_id, "method": "item/commandExecution/requestApproval", "params": {"threadId": SESSION, "turnId": turn, "itemId": f"tool-{number}", "command": "pwd"}})
        answer = read()
        assert type(answer["id"]) == type(request_id) and answer["id"] == request_id
        assert answer["result"] == {"decision": "decline" if SCENARIO == "deny" else "accept"}
        notice("item/agentMessage/delta", {"itemId": "msg", "delta": "wrong thread"}, thread_id="other")
        if SCENARIO == "snapshot":
            notice("item/completed", {"item": {"type": "agentMessage", "id": "msg", "text": "Hello 🌏\u2028\n done"}})
            notice("item/completed", {"item": {"type": "agentMessage", "id": "msg", "text": "Hello 🌏\u2028\n done"}})
        else:
            notice("item/agentMessage/delta", {"itemId": "msg", "delta": " done"})
        notice("turn/completed", {"turn": {"id": turn, "status": "completed"}})
        notice("turn/completed", {"turn": {"id": turn, "status": "completed"}})
        end_at("completed")
