#!/usr/bin/env python3
"""Check one offline integration_gate snapshot. Never run or retry a gate."""

import argparse
from dataclasses import dataclass, field
from datetime import datetime
import json
import os
from pathlib import Path
import re
import stat
import sys


# Protocol snapshot of scripts/integration_gate.py. Never execute input commands.
WORKSPACE = ["--locked", "--workspace", "--config", "scripts/integration-cargo.toml"]
STEPS = [
    ("fmt", ["cargo", "fmt", "--all", "--", "--check"]),
    ("prebuild", ["cargo", "test", *WORKSPACE, "--no-run"]),
    ("discovery", ["python", "-B", "-m", "unittest", "discover", "-s", "scripts/tests", "-v"]),
    ("workspace", ["cargo", "test", *WORKSPACE]),
    ("clippy", ["cargo", "clippy", *WORKSPACE, "--all-targets", "--", "-D", "warnings"]),
    ("diff", ["git", "diff", "--check", "HEAD"]),
]
CHANGED = "worktree or commit candidate changed during gate; rerun against the final tree"
QUEUE = "[compile-queue] "
INTERRUPTS = {-2, -9, -15, 124, 130, 137, 143}  # Popen, timeout, shell
QUEUED = {"prebuild", "workspace", "clippy"}
WAIT = re.compile(r"等待编译槽位（slots=([1-9]\d*)，优先级=[^，]+，队位=(?:\d+/\d+|任务内等待)，"
                  r"原因=[^，]+，已等=(\d+)s，当前占用: .+）\.\.\.")
ACQUIRED = re.compile(r"已获得编译槽位 slot-(\d+)（排队 (\d+\.\d)s，jobs=[^，]+，incremental=[^）]*）")
REPORT_KEYS = {"started_at", "finished_at", "head", "candidate", "after_candidate", "target_dir",
               "incremental", "before_fingerprint", "after_fingerprint", "cli_sha256", "passed",
               "checks", "error"}


class Invalid(Exception):
    """Only fixed reason codes are safe for output."""


def require(condition, reason):
    if not condition:
        raise Invalid(reason)


def result(status, reason, stage=None):
    return dict(status=status, passed=status == "passed", reason=reason, stage=stage)


class Parser(argparse.ArgumentParser):
    def error(self, message):
        # argparse normally echoes untrusted paths/arguments on stderr.
        raise Invalid("invalid_arguments")


def inputs(argv):
    parser = Parser(description=__doc__, allow_abbrev=False)
    suffixes = {"report": ".json", "log": ".log", "tree": ".tree", "exit": ".exit"}
    for key, suffix in suffixes.items():
        parser.add_argument("--" + key, metavar="ROUND" + suffix, type=Path, action="append", required=True)
    args = parser.parse_args(argv)
    paths = {}
    for key, suffix in suffixes.items():
        values = getattr(args, key)
        require(len(values) == 1, "invalid_arguments")
        path = values[0]
        require(path.suffix == suffix and path.stem not in (".", ".."), "invalid_filename")
        paths[key] = path
    require(len({path.with_suffix("") for path in paths.values()}) == 1, "mixed_round")
    return paths


def snapshot(path, limit):
    # Do not block on a pipe, follow a final symlink or consume an unbounded log.
    fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
    with os.fdopen(fd, "rb") as source:
        before = os.fstat(fd)
        require(stat.S_ISREG(before.st_mode) and before.st_size <= limit, "invalid_file")
        raw = source.read(before.st_size + 1)
        after = os.fstat(fd)
    require(len(raw) == before.st_size and before.st_ctime_ns == after.st_ctime_ns,
            "unstable_file")
    require(raw.endswith(b"\n") and b"\0" not in raw, "incomplete_file")
    return raw.decode("utf-8"), before.st_mtime


def unique_object(items):
    obj = dict(items)
    require(len(obj) == len(items), "duplicate_json_key")
    return obj


def oid(value, size):
    return (isinstance(value, str) and len(value) == size and value != "0" * size
            and re.fullmatch("[0-9a-f]+", value))


def validate_candidate(candidate, size):
    require(type(candidate) is dict and set(candidate) == {"tree", "parents", "origin_main"}
            and oid(candidate["tree"], size) and oid(candidate["origin_main"], size),
            "invalid_candidate")
    parents = candidate["parents"]
    require(type(parents) is list and len(parents) in (1, 2)
            and all(oid(p, size) for p in parents) and len(set(parents)) == len(parents),
            "invalid_parents")


@dataclass
class Trace:
    commands: list = field(default_factory=list)
    min_seconds: list = field(default_factory=list)
    waiting_slots: int = 0
    reported: bool = False
    changed: bool = False
    failure: bool = False

    @property
    def stage(self):
        return STEPS[len(self.commands) - 1][0] if self.commands else None

    def start(self, command):
        n = len(self.commands)
        require(not self.failure and n < len(STEPS), "unexpected_command")
        stage, expected = STEPS[n]
        if stage == "discovery":
            require(re.fullmatch(r"(?:/[^/\s]+)*/python(?:3(?:\.\d+)?)?", command[0]),
                    "invalid_interpreter")
            expected = [command[0], *expected[1:]]
        require(command == expected, "unexpected_command")
        self.commands.append(command)
        self.min_seconds.append(0.0)


def parse_log(text, report_name):
    trace = Trace()
    running = False
    # Do not materialize an unbounded list of lines for a newline-heavy log.
    for match in re.finditer(r"([^\n]*)\n", text):
        line = match[1]
        if trace.reported:
            require(not trace.changed and line == "Integration gate: " + CHANGED, "unexpected_tail")
            trace.changed = True
        elif line.startswith("Gate report: "):
            name = line.removeprefix("Gate report: ")
            require(name.startswith("/") and "/target/integration/" in name
                    and name.endswith("/" + report_name), "wrong_report")
            trace.reported = True
        elif line.startswith(QUEUE + "等待编译槽位"):
            event = WAIT.fullmatch(line[len(QUEUE):])
            require(trace.stage in QUEUED and not running and event, "unexpected_wait")
            slots, elapsed = map(int, event.groups())
            require(trace.waiting_slots in (0, slots) and elapsed >= trace.min_seconds[-1], "invalid_wait")
            trace.waiting_slots = slots
            # Queue heartbeats round to whole seconds, slot grants to tenths.
            trace.min_seconds[-1] = max(0, elapsed - 0.5)
        elif line.startswith(QUEUE + "已获得编译槽位 "):
            event = ACQUIRED.fullmatch(line[len(QUEUE):])
            require(trace.stage in QUEUED and not running and event, "unexpected_acquisition")
            slot, elapsed = int(event[1]), float(event[2])
            require((not trace.waiting_slots or slot < trace.waiting_slots)
                    and elapsed + 0.05 >= trace.min_seconds[-1], "invalid_acquisition")
            trace.min_seconds[-1] = max(trace.min_seconds[-1], elapsed - 0.05)
            trace.waiting_slots, running = 0, True
        elif trace.waiting_slots:
            # Neither tests nor the next command should run before acquisition.
            raise Invalid("unresolved_wait")
        elif line.startswith("+ "):
            trace.start(line[2:].split(" ", 12))
            running = False
        elif line.startswith(("Integration gate:", "Gate report:")) or not trace.stage:
            raise Invalid("unexpected_log")
        elif (line.startswith(("test result: FAILED", "FAILED (", "FAIL: ", "ERROR: ", "error:",
                               "error[", "fatal:", QUEUE + "error:", QUEUE + "未收到完整"))
              or line.endswith(" ... FAILED") or line in {"FAILED", "Killed", "Terminated", "KeyboardInterrupt"}):
            trace.failure = True
        elif line.startswith("[compile-queue]"):
            require((trace.stage in QUEUED and line.startswith(QUEUE + "槽内缓存回收: "))
                    or (trace.stage == "workspace" and line.startswith(QUEUE + "运行已编译测试（已释放编译槽）: ")),
                    "unexpected_queue_event")
            running = True
        elif line.strip():
            running = True
    require(trace.commands, "empty_log")
    return trace


def check_report(data, trace, tree, code, times):
    require(type(data) is dict and data.keys() <= REPORT_KEYS and type(data["passed"]) is bool and trace.reported,
            "invalid_report")
    started = datetime.fromisoformat(data["started_at"])
    finished = datetime.fromisoformat(data["finished_at"])
    require(started.tzinfo and finished.tzinfo and started <= finished, "invalid_time")
    tree_time, report_time, log_time, exit_time = times
    # Preserve mtimes when archiving. Allow a filesystem tick of rounding.
    require(tree_time <= started.timestamp() + 1 and finished.timestamp() <= report_time + 1
            and report_time <= log_time + 1 and log_time <= exit_time + 1, "mixed_time")
    size = len(tree)
    candidate = data["candidate"]
    validate_candidate(candidate, size)
    require(data["head"] == candidate["parents"][0] and oid(data["before_fingerprint"], 64),
            "invalid_baseline")
    require(data["incremental"] == "1" and isinstance(data["target_dir"], str)
            and data["target_dir"].startswith("/") and data["target_dir"].endswith("/target/shared-dev"),
            "invalid_build_profile")

    checks = data["checks"]
    require(type(checks) is list and len(checks) == len(trace.commands), "check_count")
    rc = 0
    remaining = (finished - started).total_seconds() + 0.01  # checks round to milliseconds
    for check, command, minimum in zip(checks, trace.commands, trace.min_seconds):
        require(not rc and type(check) is dict and set(check) == {"command", "returncode", "duration_sec"}
                and check["command"] == command, "check_order")
        rc, duration = check["returncode"], check["duration_sec"]
        require(type(rc) is int and -64 <= rc <= 255 and type(duration) in (int, float)
                and 0 <= duration <= remaining and duration + 0.001 >= minimum, "invalid_check")
        remaining -= duration
    if len(checks) > 1 and checks[1]["returncode"] == 0:
        require(oid(data["cli_sha256"], 64), "invalid_cli_digest")
    else:
        require("cli_sha256" not in data, "unexpected_cli_digest")

    if rc:
        require(not data["passed"] and not trace.changed and code == rc % 256
                and not {"after_candidate", "after_fingerprint", "error"}.intersection(data),
                "failure_conflict")
        require(tree == candidate["tree"], "wrong_tree")
        if trace.waiting_slots:
            require(rc in INTERRUPTS and not trace.failure, "unconfirmed_interrupt")
            return result("queue_interrupted", "interrupted_waiter", trace.stage)
        require(0 < rc < 124, "abnormal_exit")
        return result("test_failed", "check_failed", trace.stage)

    require(len(checks) == len(STEPS) and not trace.waiting_slots and not trace.failure,
            "incomplete_or_failed_checks")
    validate_candidate(data["after_candidate"], size)
    require(oid(data["after_fingerprint"], 64), "invalid_final_fingerprint")
    if data["after_candidate"] != candidate or data["after_fingerprint"] != data["before_fingerprint"]:
        require(not data["passed"] and trace.changed and data.get("error") == CHANGED and code == 1,
                "change_conflict")
        return result("tree_changed", "candidate_or_fingerprint_changed")
    require(data["passed"] and not trace.changed and "error" not in data and code == 0,
            "pass_conflict")
    if tree != candidate["tree"]:
        return result("tree_changed", "different_tree")
    return result("passed", "complete")


def diagnose(paths):
    tree, tree_time = snapshot(paths["tree"], 128)
    tree = tree[:-1]
    require(len(tree) in (40, 64) and oid(tree, len(tree)), "invalid_tree")
    raw, exit_time = snapshot(paths["exit"], 16)
    require(re.fullmatch(r"(?:0|-?[1-9][0-9]{0,2})\n", raw), "invalid_exit")
    code = int(raw)
    require(-64 <= code <= 255, "invalid_exit")
    log, log_time = snapshot(paths["log"], 64 << 20)
    trace = parse_log(log, paths["report"].name)
    try:
        report, report_time = snapshot(paths["report"], 1 << 20)
    except FileNotFoundError:
        require(tree_time <= log_time + 1 and log_time <= exit_time + 1, "mixed_time")
        require(not trace.reported and trace.waiting_slots and not trace.failure and code in INTERRUPTS,
                "missing_report")
        return result("queue_interrupted", "interrupted_before_report", trace.stage)
    return check_report(json.loads(report, object_pairs_hook=unique_object), trace, tree, code,
                        (tree_time, report_time, log_time, exit_time))


def main(argv):
    try:
        answer = diagnose(inputs(argv))
    except Invalid as error:
        answer = result("insufficient_evidence", str(error))
    except OSError:
        answer = result("insufficient_evidence", "missing_or_unreadable")
    except (ValueError, TypeError, KeyError, OverflowError, RecursionError):
        answer = result("insufficient_evidence", "malformed_evidence")
    print(json.dumps(answer))
    return 0 if answer["passed"] else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
