"""Offline assertions against the real example; no terminal, network or daemon."""

import json
import subprocess
from pathlib import Path

SAMPLE = Path(__file__).with_name("sample.jsonl")


def plain(tui, env, data, *args, error=None):
    p = subprocess.run([tui, *args], env=env, input=data, capture_output=True, timeout=8)
    assert b"CANARY" not in p.stdout + p.stderr, "sensitive value was printed"
    assert b"\x1b" not in p.stdout + p.stderr, "unexpected terminal control sequence"
    if error:
        assert p.returncode == 2 and not p.stdout and error.encode() in p.stderr
    else:
        assert p.returncode == 0 and not p.stderr, f"plain exit {p.returncode}"
    return p.stdout.decode().splitlines()


def offline(tui, env):
    def show(data, *args, **kwargs):
        return plain(tui, env, data, *args, **kwargs)

    lines = SAMPLE.read_bytes().splitlines()
    sessions = json.loads(lines[0])
    rows = [f"{s['status']} {s['id'][:7]} {s['name']} {s['provider']}" for s in sessions]
    replay = [
        "Paseo frames=4 bad=0 dropped=0",
        "1/4 sessions 7/7", *rows,
        "2/4 status", "localDaemon stopped", "connectedDaemon not_probed",
        "3/4 doctor error", "home error", "daemon skipped", "relay skipped",
        "4/4 doctor ok", "home ok", "daemon skipped", "relay skipped",
    ]
    assert show(b"", "--replay", SAMPLE) == replay
    pretty = json.dumps(sessions, ensure_ascii=False, indent=2).encode()
    assert show(pretty, "--filter", "发布", "-")[1:] == ["1/1 sessions 2/7", rows[0], rows[3]]
    assert show(pretty, "--filter", "BuIlD")[2:] == [rows[2]]
    assert show(pretty, "--filter", "idle")[2:] == [rows[i] for i in (1, 3, 5, 6)]
    assert show(pretty, "--filter", "absent")[1:] == ["1/1 sessions 0/7", "(empty)"]
    assert show(b"[]")[1:] == ["1/1 sessions 0/0", "(empty)"]
    # A cell can be long, but its UTF-8 label is never split at a byte boundary.
    long = [dict(sessions[0], id="task-42", name="界" * 1000, provider="a" * 90)]
    assert show(json.dumps(long).encode())[2:] == ["running task-42 " + "界" * 96 + " " + "a" * 48]
    show(b"", error="no valid frames")
    show(b"{CANARY", error="no valid frames")
    show(b"[]\n[]", error="no valid frames")
    show(b"[]", "--filter", "x" * 65, error="filter")
    show(b"", "CANARY\x1b[2J", error="input")

    # Bad JSON, wrong shapes, invalid UTF-8 and an overlong record cannot
    # consume a slot or swallow the next record, including a final line w/o LF.
    bad = [b"{CANARY", b"\xff", b"null", b"{}", b"[{}]", b'{"ok":false,"checks":[{}]}',
           b'{"connectedDaemon":"CANARY"}', b'{"ok":true,"checks":[{"name":"home","status":"error"}]}',
           b"[" * 1024 + b"]" * 1024, b"[]" + b" " * (256 * 1024) + b"[]"]
    mixed = b"\n".join([lines[0], *bad, b"", *lines[1:]])
    recovered = show(mixed, "--replay")
    assert recovered == [f"Paseo frames=4 bad={len(bad)} dropped=0", *replay[1:]]
    show(b"\n".join(bad), "--replay", error="no valid frames")
    show(b"[]" + b" " * (256 * 1024), error="no valid frames")
    # An exact-cap frame and a final non-newline row are both valid.
    assert show(b"[]".ljust(256 * 1024) + b"\n[]", "--replay")[0] == "Paseo frames=2 bad=0 dropped=0"
    show(b"[]\n" * 4097, "--replay", error="limit")
    show(b"[]\n" + b" " * (8 * 1024 * 1024), "--replay", error="limit")
    history = b"\n".join(json.dumps([dict(sessions[0], name=f"item{i}")]).encode()
                          for i in range(40))
    retained = show(history, "--replay")
    assert retained[0] == "Paseo frames=32 bad=0 dropped=8"
    assert retained[2::2] == [f"running a000001 item{i} pi/edge" for i in range(8, 40)]
    limited = show(json.dumps([sessions[0]] * 260).encode())
    assert limited[1] == "1/1 sessions 256/256 truncated=4" and limited[2:] == [rows[0]] * 256

    # Secrets in fields that should be ignored, and hostile values in the
    # fields the user can actually see. No ANSI, OSC, C1 or bidi direction tricks.
    hidden = dict(token="CANARY", password="CANARY", labels={"api_key": "CANARY"},
                  cwd="CANARY", details={"secret": "CANARY"}, message="CANARY")
    attacks = ["\x1b[2JCANARY", "\x1b]52;c;CANARY\x07", "\x9b31mCANARY", "\r\nCANARY",
               "\u202eCANARY", "ToKeN=CANARY", "Bearer CANARY", "password:CANARY",
               "https://me:CANARY@host/"]
    unsafe = [dict(sessions[0], **hidden, name=s, provider="sk-CANARY") for s in attacks]
    report = json.loads(lines[2])
    report["checks"][0].update(hidden)
    batch = [unsafe, dict(json.loads(lines[1]), **hidden, note="CANARY"), report]
    output = show(b"\n".join(json.dumps(x).encode() for x in batch), "--replay")
    assert output[2:2 + len(attacks)] == ["running a000001 [hidden] [hidden]"] * len(attacks)
    assert output[-3:] == ["home error", "daemon skipped", "relay skipped"]
