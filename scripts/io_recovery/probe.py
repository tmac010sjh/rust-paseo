"""Offline libtest driver. Only the child calls the actual Rust storage APIs."""

from dataclasses import dataclass
import errno
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess

ROOT = Path(__file__).resolve().parents[2]
# The queue may remap the CARGO_TARGET_DIR environment variable for long-lived
# worktrees. Pin the shared cache explicitly in the Cargo arguments as well.
SHARED = "/home/ubuntu/ws/project/rust-paseo/target/shared-dev"
BUILD = ["cargo", "test", "--offline", "--locked", "-p", "paseo-storage", "--lib",
         "--no-run", "--target-dir", SHARED, "--message-format=json-render-diagnostics"]
TEST = "io_recovery::probe::child"


class Mismatch(Exception):
    pass


def check(condition, what):
    # Checks must survive PYTHONOPTIMIZE.
    if not condition:
        raise Mismatch(what)


def build(directory):
    env = dict(os.environ, CARGO_INCREMENTAL="1", CARGO_BUILD_JOBS="3",
               CARGO_TARGET_DIR=SHARED)
    result = subprocess.run(BUILD, env=env, cwd=ROOT, stdout=subprocess.PIPE,
                            timeout=900, check=True, text=True)
    targets = []
    for line in result.stdout.splitlines():
        if not line.startswith("{"):
            continue
        msg = json.loads(line)
        if (msg.get("reason") == "compiler-artifact" and msg["executable"] and
                msg["target"]["name"] == "paseo_storage" and msg["profile"]["test"]):
            targets.append(Path(msg["executable"]))
    check(len(targets) == 1, "missing or ambiguous libtest artifact")
    # A later build from a sibling worktree may replace the shared output.
    binary = directory / "probe"
    shutil.copy(targets[0], binary)
    return binary


@dataclass(frozen=True)
class Fault:
    site: str
    mode: str

    @property
    def killed(self):
        return self.mode in ("torn", "before", "after")

    @property
    def acknowledged(self):
        return self.mode == "short" or self.site == "ack"


def validate_reply(op, fault, status, messages):
    killed = fault and fault.killed
    check(status == (-signal.SIGKILL if killed else 0), f"{op}: unexpected exit {status}")
    hits = [m for m in messages if "hit" in m]
    check(len(hits) == int(fault is not None), f"{op}: missing or extra fault")
    if fault:
        hit, = hits
        check((hit["hit"], hit["mode"]) == (fault.site, fault.mode), "wrong fault")
        check((hit["bytes"] > 0) == (fault.mode in ("short", "partial", "torn")),
              "short write not observed")
        check(messages[-1 if fault.site == "ack" else 0] == hit, "wrong ack ordering")
    replies = [m for m in messages if "op" in m]
    check(len(messages) == len(replies) + len(hits), "unknown event")
    if killed and not fault.acknowledged:
        check(not replies, "unexpected ack before crash")
        return None
    check(len(replies) == 1 and replies[0]["op"] == op, f"{op}: missing or extra reply")
    reply, = replies
    if fault and not fault.acknowledged:
        # A sweep reports per-agent failures, unlike a single-agent write.
        if op == "cleanup":
            check(reply["ok"] and reply["value"]["errors"] == 1, "cleanup hid I/O failure")
            return reply["value"]
        check(reply == {"ok": False, "errno": errno.EIO, "op": op}, "false success or wrong error")
        return None
    check(reply["ok"] is True, f"{op}: expected success")
    return reply["value"]


class Probe:
    def __init__(self, binary, directory):
        self.binary = binary
        self.home = directory / "home"
        self.home.mkdir(mode=0o700)
        self.data = self.home / "timelines"
        self.trace = []
        self.ledger = directory / "parent.jsonl"

    def record(self, record):
        with self.ledger.open("a") as stream:
            stream.write(json.dumps(record, separators=(",", ":")) + "\n")
            stream.flush()
            os.fsync(stream.fileno())

    def call(self, op, fault=None, **params):
        request = {"op": op, "fault": vars(fault) if fault else None, **params}
        self.record({"request": request})
        result = subprocess.run([self.binary, "--ignored", "--exact", TEST, "--nocapture", "--test-threads=1"],
                                cwd=self.home, input=json.dumps(request), text=True, timeout=15,
                                env={"HOME": str(self.home), "RP12C_CHILD": "1", "TMPDIR": str(self.home)},
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        messages = [json.loads(line[6:]) for line in result.stdout.splitlines()
                    if line.startswith("RP12C ")]
        self.trace.append({"op": op, "exit": result.returncode,
                           "hits": [m for m in messages if "hit" in m]})
        if result.returncode not in (0, -signal.SIGKILL):
            raise Mismatch(f"{op}: child exit {result.returncode}: " +
                           result.stderr.replace(str(self.home), "<home>")[-500:])
        if result.returncode == 0:
            check("test result: ok. 1 passed;" in result.stdout, "empty test selection")
        value = validate_reply(op, fault, result.returncode, messages)
        # Record observed receipts, not the prediction used to check the fault.
        acknowledged = any(m.get("ok") is True for m in messages)
        if op == "cleanup" and acknowledged:
            acknowledged = value["errors"] == 0
        self.trace[-1].update(ack=acknowledged, errno=next((m["errno"] for m in messages if "errno" in m), None))
        self.record({"ack": acknowledged, "op": op, "exit": result.returncode})
        return value


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()
