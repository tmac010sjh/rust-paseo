#!/usr/bin/env python3
"""rp-6t: exercise structured output through an explicit, offline Rust CLI build."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import tempfile
import time
from contextlib import contextmanager

from peer import endpoint


SCHEMA = {"type": "object", "required": ["ok", "count"], "additionalProperties": False,
          "properties": {"ok": {"const": True}, "count": {"type": "integer", "minimum": 1}}}
VALID = {"ok": True, "count": 2}
FAILED = "OUTPUT_SCHEMA_FAILED"
MISMATCH = "Agent response did not match the required output schema"
EMPTY = "Agent finished without a structured output message"
DENIED = ("[PROVIDER_PERMISSION_DENIED] Provider denied the request (HTTP 403): "
          "offline HTTP 403: fixture denied")


def check(condition, reason):
    if not condition:
        raise AssertionError(reason)


def unique_object(pairs):
    obj = dict(pairs)
    check(len(obj) == len(pairs), "duplicate JSON field")
    return obj


def outcome(process, code=None, message=None, details=None):
    check(process.returncode == (1 if code else 0), f"unexpected exit {process.returncode}")
    output, other = ((process.stderr, process.stdout) if code else (process.stdout, process.stderr))
    check(not other, "unexpected stdout" if code else "unexpected stderr")
    check(0 < len(output) <= 8192, "empty or excessive JSON output")
    value = json.loads(output.decode("utf-8"), object_pairs_hook=unique_object)
    if code:
        expected = {"code": code, "message": message}
        if details:
            expected["details"] = details
        check(value == {"error": expected}, f"expected only {code} with its diagnostic")
    return value


def pin_build(source, root):
    # An adjacent queued build may replace the shared executable between cases.
    binary = root / "rust-paseo"
    try:
        os.link(source, binary)
    except OSError:
        shutil.copy(source, binary)
    with binary.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    return binary, {"sha256": digest, "bytes": binary.stat().st_size}


class Harness:
    def __init__(self, binary, root):
        self.binary = binary
        self.home = root / "daemon"
        self.cwd = root / "work"
        self.cwd.mkdir()
        commands = root / "bin"
        commands.mkdir()
        shutil.copyfile(Path(__file__).with_name("provider.py"), commands / "pi")
        (commands / "pi").chmod(0o700)
        (commands / "git").symlink_to("/usr/bin/git")
        self.options = dict(cwd=self.cwd, stdin=subprocess.DEVNULL, env={
            "HOME": str(root), "PATH": str(commands), "TMPDIR": str(root), "LANG": "C.UTF-8",
        })
        self.cases = {}
        self.phase = "start"

    @contextmanager
    def daemon(self):
        args = [self.binary, "--home", self.home, "daemon", "start", "--foreground",
                "--listen", "127.0.0.1:0", "--json"]
        daemon = subprocess.Popen(args, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                                  start_new_session=True, **self.options)
        try:
            deadline = time.monotonic() + 10
            while True:
                check(daemon.poll() is None, "daemon exited during startup")
                check(time.monotonic() < deadline, "daemon did not publish an endpoint")
                try:
                    record = json.loads((self.home / "paseo.pid").read_text())
                except (FileNotFoundError, json.JSONDecodeError):
                    record = {}
                if isinstance(record.get("listen"), str):
                    host, port = record["listen"].rsplit(":", 1)
                    check(record["pid"] == daemon.pid and host == "127.0.0.1"
                          and 0 < int(port) <= 65535 and int(port) != 6767, "wrong daemon endpoint")
                    break
                time.sleep(0.02)
            yield
            check(daemon.poll() is None, "daemon exited during verification")
        finally:
            daemon.terminate()
            try:
                daemon.wait(timeout=12)
            except subprocess.TimeoutExpired:
                daemon.kill()
                daemon.wait()
                raise
        check(daemon.returncode == 0, "daemon shutdown failed")

    def invoke(self, *args, host=None):
        target = ["--host", host] if host else ["--home", self.home]
        return subprocess.run([self.binary, *target, "--json", *args],
                              timeout=15, capture_output=True, **self.options)

    def run(self, name, code=None, message=None, *, details=None, schema=SCHEMA, no_wait=False,
            wait=None, history=None):
        self.phase = name
        args = ["run", name, "--provider", "pi", "--wait-timeout", "1s" if name == "timeout" else "5s"]
        if schema is not None:
            args += ["--output-schema", schema if isinstance(schema, str) else json.dumps(schema)]
        if no_wait:
            args.append("--no-wait")
        if wait is None:
            process = self.invoke(*args)
        else:
            with endpoint(name, schema, wait, history) as host:
                process = self.invoke(*args, host=host)
        value = outcome(process, code, message, details)
        if not code:
            # Python otherwise equates JSON true with the integer 1.
            check(json.dumps(value, sort_keys=True) == json.dumps(VALID, sort_keys=True),
                  "stdout must contain only the typed result")
        self.cases[name] = {"exit": process.returncode, "code": code}


def daemon_cases(h):
    with h.daemon():
        h.run("bad-json", "INVALID_OUTPUT_SCHEMA", "Failed to parse output schema JSON", schema="{bad")
        h.run("bad-type", "INVALID_OUTPUT_SCHEMA", "Invalid or unresolved output schema",
              schema={"type": "wrong"})
        h.run("missing-file", "ENOENT", "Failed to read output schema file", schema="absent.json")
        h.run("no-wait", "INVALID_OPTIONS", "--output-schema cannot be used with --no-wait", no_wait=True)
        h.phase = "preflight"
        check(outcome(h.invoke("workspace", "ls")) == [] and outcome(h.invoke("ls", "--all", "--global")) == [],
              "invalid arguments allocated resources")

        h.run("valid")
        (h.cwd / "schema.json").write_text(json.dumps(SCHEMA))
        h.run("fenced", schema="schema.json")
        h.run("retry")
        h.run("mismatch", FAILED, MISMATCH, details="/count: 0 is less than the minimum of 1")
        h.run("malformed", FAILED, MISMATCH, details="Invalid JSON: expected ident at line 1 column 2")
        h.run("empty", FAILED, EMPTY)
        h.run("provider-error", FAILED, DENIED)
        h.run("plain-error", "AGENT_TURN_FAILED", DENIED, schema=None)
        h.run("timeout", FAILED, "Timed out waiting for structured output")
        h.phase = "attempts"
        attempts = {"valid": 1, "fenced": 1, "retry": 2, "mismatch": 3, "malformed": 3,
                    "empty": 1, "provider-error": 1, "plain-error": 1, "timeout": 1}
        agents = outcome(h.invoke("ls", "--all", "--global"))
        check(len({agent["id"] for agent in agents}) == len(attempts), "unexpected agent count")

    # Inspect after shutdown so delayed, extra attempts cannot escape the check.
    turns = [json.loads(line) for line in (h.cwd / "turns.jsonl").read_text().splitlines()]
    check(len(turns) == sum(attempts.values()), "unexpected number of provider prompts")
    sessions = set()
    for case, count in attempts.items():
        rows = [turn for turn in turns if turn["case"] == case]
        check([row["correction"] for row in rows] == [False] + [True] * (count - 1),
              f"{case}: incorrect correction count")
        check(all(row["schema"] == (case != "plain-error") for row in rows), f"{case}: wrong prompt")
        ids = {row["session"] for row in rows}
        check(len(ids) == 1 and not sessions.intersection(ids), f"{case}: wrong provider session")
        sessions.update(ids)
        h.cases[case]["prompts"] = len(rows)


def peer_cases(h):
    valid = json.dumps(VALID)
    ignored = [("assistant_message", " \n"), ("user_message", '{"ok":true,"count":3}')]
    history = [("assistant_message", '{"ok":true,"count":1}'),
               ("assistant_message", valid), *ignored]
    h.run("peer-direct", wait={"status": "idle", "lastMessage": valid})
    h.run("peer-null", wait={"status": "idle", "lastMessage": None}, history=history)
    h.run("peer-blank", wait={"status": "idle", "lastMessage": " \n"}, history=history)
    h.run("peer-empty", FAILED, EMPTY, wait={"status": "idle"}, history=ignored)

    # A stale valid message must never mask a terminal status or RPC rejection.
    for status, code, diagnostic in [
        ("permission", FAILED, "Agent is waiting for permission before producing structured output"),
        ("timeout", FAILED, "Timed out waiting for structured output"),
        ("error", FAILED, "Agent failed before producing structured output"),
        ("unknown", "PROTOCOL_ERROR", "Invalid structured run completion status"),
    ]:
        h.run("peer-" + status, code, diagnostic, wait={"status": status, "lastMessage": valid})
    marker = "WORKER_LIVENESS_TIMEOUT: workerId=w1, roundId=r1"
    for name, code, error in [("provider", FAILED, "offline provider failure"),
                              ("embedded", FAILED, "provider: " + marker),
                              ("liveness", "WORKER_LIVENESS_TIMEOUT", marker)]:
        h.run("peer-" + name, code, error, wait={"status": "error", "error": error, "lastMessage": valid})
    h.run("peer-rejected", "AGENT_NOT_FOUND", "Agent not found",
          wait={"error": {"code": "AGENT_NOT_FOUND", "message": "Agent not found"}, "lastMessage": valid})


def interrupted(signum, frame):
    raise KeyboardInterrupt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    args = parser.parse_args()
    signal.signal(signal.SIGTERM, interrupted)
    with tempfile.TemporaryDirectory(prefix="cli-outcomes-", dir="/tmp") as tmp:
        root = Path(tmp)
        binary, build = pin_build(args.binary.resolve(strict=True), root)
        harness = Harness(binary, root)
        try:
            daemon_cases(harness)
            peer_cases(harness)
        except Exception as exc:
            print(json.dumps({"ok": False, "build": build, "case": harness.phase,
                              "reason": str(exc) if isinstance(exc, AssertionError) else type(exc).__name__}))
            return 1
    print(json.dumps({"ok": True, "build": build, "cases": harness.cases}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
