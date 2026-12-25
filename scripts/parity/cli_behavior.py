#!/usr/bin/env python3
"""Replay reviewed CLI argument combinations against a fresh v0.21 Node oracle."""
from __future__ import annotations

import argparse
from collections import Counter
import hashlib
import itertools
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
from typing import Any

if __package__:
    from . import matrix as m
else:
    import matrix as m

BASE = Path(__file__).resolve().parent
ABSENT = "rp5l-absent"
ORACLE = f"isolated-upstream-node-v{m.UPSTREAM_VERSION}"


def cases() -> list[dict[str, Any]]:
    """Generate only these commands; saved evidence is never used as argv."""
    rows = []

    def add(path, variant, args, target="home"):
        rows.append({"id": f"{'.'.join(path)}:{variant}", "path": path, "target": target, "args": args})

    for target in ("home", "host"):
        add(["project", "create"], target + "-default", [], target)
        add(["project", "create"], target + "-explicit", ["{folder}"], target)
    for prefix in ([], ["agent"]):
        for command, options in (
            ("send", [("pos", ["message"]), ("flag", ["--prompt", "inline"]), ("file", ["--prompt-file", "prompt.txt"])]),
            ("stop", [("id", [ABSENT]), ("all", ["--all"]), ("cwd", ["--cwd", "{cwd}"])]),
        ):
            for size in range(4):
                for chosen in itertools.combinations(options, size):
                    args = [ABSENT, "--no-wait"] if command == "send" else []
                    for _, extra in chosen:
                        args.extend(extra)
                    add([*prefix, command], "-".join(name for name, _ in chosen) or "none", args)
        for variant, prompt in (("blank", ["  "]), ("blank-flag", ["  ", "--prompt", "inline"]),
                                ("blank-file", ["--prompt-file", "blank.txt"]),
                                ("absent-file", ["--prompt-file", "absent.txt"])):
            add([*prefix, "send"], variant, [ABSENT, "--no-wait", *prompt])
        for name, ids in (("no-id", []), ("absent", [ABSENT]), ("uuid", [m.missing.ABSENT_UUID])):
            add([*prefix, "archive"], name, ids)
            add([*prefix, "archive"], name + "-force", [*ids, "--force"])
    return rows


def vector_hash() -> str:
    return hashlib.sha256(m._json_dump(cases()).encode()).hexdigest()


# A missing Agent is a *post-parse* observation, not an argument error. Never
# record a generic network/send failure as a successful parse.
ERRORS = {
    "MISSING_PATH": (("create",), "missing_path"),
    "MISSING_ARGUMENT": (("stop",), "missing_target"),
    "MISSING_PROMPT": (("send",), "missing_prompt"),
    "CONFLICTING_PROMPT_INPUT": (("send",), "conflicting_prompt"),
    "PROMPT_FILE_READ_ERROR": (("send",), "file_unreadable"),
    "ENOENT": (("send",), "file_unreadable"),
    "SEND_FAILED": (("send",), "agent_missing"),
    "AGENT_NOT_FOUND": (("send", "stop"), "agent_missing"),
}
CLAP_MISSING = {"create": ("<PATH>", "missing_path"), "send": ("--prompt-file", "missing_prompt"),
                "stop": ("--cwd", "missing_target")}


def _archive_diagnostic(case, rc):
    """Bind live and replayed archive diagnostics to the selector and the exact alias."""
    path, args = case["path"], case["args"]
    invalid = m.MatrixError(f"invalid archive observation for {case['id']}")
    if path not in (["archive"], ["agent", "archive"]) or case["target"] != "home":
        raise invalid
    row = {"id": case["id"], "exit": rc, "code": None, "outcome": "missing_id"}
    if args in ([], ["--force"]):
        if rc == 1:
            return {**row, "format": "commander"}, "error: missing required argument 'id'\n"
        if rc == 2:
            usage = " ".join([*path, *args, "<ID>"])
            return {**row, "format": "clap"}, (
                "error: the following required arguments were not provided:\n  <ID>\n\n"
                f"Usage: rust-paseo {usage}\n\nFor more information, try '--help'.\n")
    elif rc == 1 and args[0] in (ABSENT, m.missing.ABSENT_UUID) and args[1:] in ([], ["--force"]):
        code = "AGENT_NOT_FOUND"
        return {**row, "format": "json", "code": code, "outcome": "agent_missing"}, {"error": {
            "code": code, "message": f"Agent not found: {args[0]}", "details": 'Use "paseo ls" to list available agents'}}
    raise invalid


def _json_result(raw, invalid):
    try:
        return json.loads(raw)
    except ValueError:
        raise invalid from None


def observe(case, completed, cwd: Path) -> dict[str, Any]:
    """Reduce output to a closed vocabulary. Do not put raw diagnostics in errors."""
    rc = completed.returncode
    command = case["path"][-1]
    row = {"id": case["id"], "exit": rc, "format": "json", "code": None}
    invalid = m.MatrixError(f"unrecognized isolated CLI result for {case['id']} (exit {rc})")
    if rc not in (0, 1, 2) or (completed.stdout.strip() if rc else completed.stderr.strip()):
        raise invalid
    raw = completed.stderr if rc else completed.stdout
    if command == "archive":
        diagnostic, expected = _archive_diagnostic(case, rc)
        actual = _json_result(raw, invalid) if diagnostic["format"] == "json" else raw
        if completed.stdout or actual != expected:
            raise invalid
        return diagnostic
    if rc == 2:
        marker, reason = CLAP_MISSING[command]
        if not raw.startswith("error:") or "Usage: rust-paseo " + " ".join(case["path"]) not in raw:
            raise invalid
        if "the following required arguments were not provided" in raw and marker in raw:
            return {**row, "format": "clap", "outcome": reason}
        if command == "send" and "cannot be used with" in raw and "--prompt" in raw:
            return {**row, "format": "clap", "outcome": "conflicting_prompt"}
        raise invalid
    data = _json_result(raw, invalid)
    if not isinstance(data, dict):
        raise invalid
    if not rc:
        if command == "stop" and type(data.get("stoppedCount")) is int and data["stoppedCount"] == 0 and data.get("agentIds") == []:
            return {**row, "outcome": "stopped_zero"}
        if command == "create" and isinstance(data.get("projectId"), str) and data["projectId"]:
            for path, outcome in ((cwd, "created_cwd"), (cwd / "folder", "created_folder")):
                if data.get("path") == str(path):
                    return {**row, "outcome": outcome}
        raise invalid
    error = data.get("error")
    if not isinstance(error, dict) or not isinstance(error.get("code"), str):
        raise invalid
    code = error["code"]
    if code not in ERRORS or command not in ERRORS[code][0]:
        raise invalid
    if code == "SEND_FAILED" and error.get("message") != f"Failed to send message: Agent not found: {ABSENT}":
        raise invalid
    if code in ("ENOENT", "PROMPT_FILE_READ_ERROR") and "absent.txt" not in case["args"]:
        raise invalid
    return {**row, "code": code, "outcome": ERRORS[code][1]}


def _check_row(case: dict, row: Any, side: str) -> None:
    if (not isinstance(row, dict) or set(row) != {"id", "outcome", "exit", "format", "code"}
            or row["id"] != case["id"] or type(row["exit"]) is not int):
        raise m.MatrixError("incomplete or reordered CLI evidence")
    command = case["path"][-1]
    if command == "archive":
        expected, _ = _archive_diagnostic(case, row["exit"])
        if row != expected or (side == "node" and row["format"] == "clap"):
            raise m.MatrixError(f"invalid CLI observation for {case['id']}")
        return
    code, outcome = row["code"], row["outcome"]
    if row["format"] == "json" and row["exit"] == 0 and code is None:
        if ((command == "stop" and outcome == "stopped_zero")
                or (command == "create" and outcome in ("created_cwd", "created_folder"))):
            return
    if row["format"] == "json" and row["exit"] == 1 and isinstance(code, str) and code in ERRORS:
        if command in ERRORS[code][0] and outcome == ERRORS[code][1]:
            if outcome != "file_unreadable" or "absent.txt" in case["args"]:
                return
    if row["format"] == "clap" and row["exit"] == 2 and code is None:
        if outcome == CLAP_MISSING[command][1] or (command == "send" and outcome == "conflicting_prompt"):
            return
    raise m.MatrixError(f"invalid CLI observation for {case['id']}")


def check_trace(trace: Any, side: str, packages: dict) -> None:
    """Validate the fixed corpus and build identity before any comparison."""
    if (not isinstance(trace, dict) or set(trace) != {"schema_version", "source", "records"}
            or type(trace["schema_version"]) is not int or trace["schema_version"] != 1):
        raise m.MatrixError("invalid CLI capture envelope")
    check_source(trace["source"], side, packages, vector_hash())
    expected = cases()
    if not isinstance(trace["records"], list) or len(trace["records"]) != len(expected):
        raise m.MatrixError("incorrect number of CLI observations")
    for case, row in zip(expected, trace["records"], strict=True):
        _check_row(case, row, side)


def check_source(source: Any, side: str, packages: dict, vector: str, *, oracle=ORACLE) -> None:
    fields = {"side", "oracle", "cli_sha256", "server_sha256", "vector_sha256"}
    if side == "rust":
        fields.add("source_revision")
    if (not isinstance(source, dict) or set(source) != fields or source["side"] != side
            or source["oracle"] != oracle or source["server_sha256"] != packages["server"]["tree_sha256"]
            or source["vector_sha256"] != vector):
        raise m.MatrixError("CLI evidence source, server, or argument vector mismatch")
    if side == "node":
        if source["cli_sha256"] != packages["cli"]["tree_sha256"]:
            raise m.MatrixError("Node CLI does not match the upstream contract")
    elif (side != "rust" or not isinstance(source["source_revision"], str)
          or not re.fullmatch("[0-9a-f]{40}", source["source_revision"])
          or not isinstance(source["cli_sha256"], str) or not re.fullmatch("[0-9a-f]{64}", source["cli_sha256"])):
        raise m.MatrixError("invalid Rust CLI build evidence")


def verify_listener(home: Path, endpoint: str, pid: int) -> None:
    lock = m._load_json(home / "paseo.pid")
    if (not isinstance(lock, dict) or lock.get("pid") != pid or lock.get("listen") != endpoint
            or "unixSocket" in lock):
        raise m.MatrixError("CLI oracle PID or listener changed")


def pin_cli(root: Path, binary: Path, cargo_messages: Path) -> tuple[Path, dict]:
    binary = binary.resolve()
    revision = m._verify_rust_build(binary, cargo_messages, m._default_rust_root(), cli=True)
    digest = m._sha256(binary)
    pinned = root / "rust-paseo"
    shutil.copy(binary, pinned)
    if m._sha256(pinned) != digest or binary.stat().st_mtime_ns > cargo_messages.stat().st_mtime_ns:
        raise m.MatrixError("Rust CLI changed during pinning")
    return pinned, dict(side="rust", cli_sha256=digest, source_revision=revision)


def run_case(command, context, cwd, case, args):
    """Keep the exact global option order for argument probes and their RPC witnesses."""
    home, endpoint, env, pid = context
    verify_listener(home, endpoint, pid)
    target = ["--home", str(home)] if case["target"] == "home" else ["--host", endpoint]
    try:
        completed = subprocess.run([*command, "--json", *target, *case["path"], *args], env=env,
                                   cwd=cwd, stdin=subprocess.DEVNULL, capture_output=True, text=True,
                                   timeout=20, check=False)
    except (OSError, UnicodeError, subprocess.TimeoutExpired):
        raise m.MatrixError(f"isolated CLI failed to run {case['id']}") from None
    verify_listener(home, endpoint, pid)
    return completed


def _run_oracle(root: Path, upstream: Path, cli: list[str]) -> list[dict[str, Any]]:
    home = root / "node-home" / ".paseo"
    worker = [*m._node_command(upstream, root), "--publish-cli"]
    rows = []
    with m._isolated_daemon("Node", root, home, worker) as (endpoint, env, pid):
        env = {**env, "PASEO_DISABLE_UPDATE_CHECK": "1"}
        for index, case in enumerate(cases()):
            cwd = root / f"case-{index}"
            cwd.mkdir(mode=0o700)
            (cwd / "folder").mkdir(mode=0o700)
            (cwd / "prompt.txt").write_text("from file\n", encoding="utf-8")
            (cwd / "blank.txt").write_text("  \n", encoding="utf-8")
            paths = {"{cwd}": str(cwd), "{folder}": str(cwd / "folder")}
            args = [paths.get(arg, arg) for arg in case["args"]]
            completed = run_case(cli, (home, endpoint, env, pid), cwd, case, args)
            rows.append(observe(case, completed, cwd))
    return rows


def capture(upstream: Path, binary: Path | None = None, cargo_messages: Path | None = None) -> dict[str, Any]:
    if (binary is None) != (cargo_messages is None):
        raise m.MatrixError("both Rust CLI build inputs are required")
    upstream = upstream.resolve()
    packages = m._package_inventory(upstream)
    source = {"oracle": ORACLE, "server_sha256": packages["server"]["tree_sha256"], "vector_sha256": vector_hash()}
    with tempfile.TemporaryDirectory(prefix="paseo-parity-cases-") as temporary:
        root = Path(temporary)
        if binary is None:
            entry, node = m._find_cli_bin(upstream), shutil.which("node")
            if entry is None or not node:
                raise m.MatrixError("upstream CLI or Node is missing")
            cli = [node, str(entry)]
            source.update(side="node", cli_sha256=packages["cli"]["tree_sha256"])
        else:
            pinned, build = pin_cli(root, binary, cargo_messages)
            digest = build["cli_sha256"]
            source.update(build)
            cli = [str(pinned)]
        rows = _run_oracle(root, upstream, cli)
        if binary is not None and m._sha256(pinned) != digest:
            raise m.MatrixError("pinned Rust CLI changed during capture")
    trace = {"schema_version": 1, "source": source, "records": rows}
    check_trace(trace, source["side"], packages)
    return trace


# Keep actions grouped by cause rather than treating aliases as separate bugs.
_REPAIRS = {
    "project-target": (
        "区分本地 home 与显式 host：本地缺省为 cwd，显式 host 缺路径时核对 MISSING_PATH 和 JSON 退出码。",
        ["args.rs", "execute.rs", "args_tests.rs"],
    ),
    "stop-selection": (
        "复核 ID 与 --all/--cwd 并存时的选择优先级。先在空实例核对零中断；扩大中断范围前另做安全审查。",
        ["execute.rs", "execute_tests.rs"],
    ),
    "missing-agent": (
        "区分 send 前置查询与服务端发送错误，核对缺失 ID 的 JSON error.code，不要把所有发送失败归为同类。",
        ["execute.rs", "execute_tests.rs"],
    ),
    "prompt-blank": (
        "分别复核空白位置参数与非空 --prompt 共存、空白文件读入后的校验顺序；不要绕开内容或长度保护。",
        ["args.rs", "lib.rs", "lib_tests.rs"],
    ),
    "prompt-file": (
        "对照不存在的 --prompt-file 返回的 JSON 错误码，保留文件路径脱敏。",
        ["lib.rs", "lib_tests.rs"],
    ),
    "argument-error": (
        "核对 --json 下缺少或冲突参数的错误码和退出码；覆盖 clap 在命令执行前直接退出及两级命令。",
        ["args.rs", "main.rs", "args_tests.rs"],
    ),
}


def _repair_group(case: dict, upstream: dict) -> str:
    command = case["path"][-1]
    if command == "create":
        return "project-target"
    if command == "stop" and case["args"]:
        return "stop-selection"
    if ":blank" in case["id"]:
        return "prompt-blank"
    if upstream["outcome"] == "file_unreadable":
        return "prompt-file"
    if upstream["outcome"] == "agent_missing":
        return "missing-agent"
    return "argument-error"


def report(traces: Path) -> dict[str, Any]:
    packages = m._load_json(BASE / "contracts.json")["upstream"]["packages"]
    pair = {}
    for side in ("node", "rust"):
        trace = m._load_json(traces / f"{side}-cli-cases.json")
        check_trace(trace, side, packages)
        pair[side] = trace
    items, repairs = [], {}
    counts = {"match": 0, "outcome_changed": 0, "diagnostic_only": 0}
    for case, node, rust in zip(cases(), pair["node"]["records"], pair["rust"]["records"], strict=True):
        changes = [key for key in ("outcome", "exit", "format", "code") if node[key] != rust[key]]
        category = "outcome_changed" if "outcome" in changes else "diagnostic_only" if changes else "match"
        counts[category] += 1
        identifier = "cli-case:" + case["id"]
        item = {"id": identifier, "cli_item_id": "cli:" + ".".join(case["path"]),
                "target": case["target"], "arguments": case["args"], "category": category, "changes": changes,
                "upstream": {k: v for k, v in node.items() if k != "id"},
                "rust": {k: v for k, v in rust.items() if k != "id"}}
        if changes:
            group = _repair_group(case, node)
            action, targets = _REPAIRS[group]
            repair_id = "repair:cli-case:" + group
            repair = repairs.setdefault(repair_id, {
                "id": repair_id, "item_ids": [], "severity": "medium", "action": action,
                "targets": ["crates/paseo-cli/src/" + target for target in targets],
            })
            if category == "outcome_changed":
                repair["severity"] = "high"
            repair["item_ids"].append(identifier)
            item["repair_id"] = repair_id
        items.append(item)
    return {"schema_version": 1, "status": "differences" if repairs else "match",
            "summary": {"cases": len(items), **counts, "repair_groups": len(repairs)},
            "sources": {side: trace["source"] for side, trace in pair.items()},
            "items": items, "repairs": list(repairs.values())}


def audited_batch(root, upstream, command, side, *, mode, journal_name, plan, control, observe):
    """Bracket each primary case with real Node reads; adjacent cases share a boundary."""
    home = root / "node-home" / ".paseo"
    worker = [*m._node_command(upstream, root), mode]
    oracle = [shutil.which("node"), str(m._find_cli_bin(upstream))]
    journal = root / journal_name
    rows, prefix, controls = [], [], Counter()
    with m._isolated_daemon("Node", root, home, worker) as (endpoint, env, pid):
        ctx = (home, endpoint, {**env, "PASEO_DISABLE_UPDATE_CHECK": "1"}, pid)

        def run(case, cmd, peer):
            # A semantic path needn't be an argv prefix (usage --agent ID ls).
            invocation = {**case, "path": case["argv"]} if "argv" in case else case
            result = run_case(cmd, ctx, root / "project", invocation, case.get("args", []))
            logged = journal.read_text().splitlines()
            if logged[:len(prefix)] != prefix:
                raise m.MatrixError(f"{journal_name} audit prefix changed")
            lines = logged[len(prefix):]
            prefix.extend(lines)
            return observe(case, peer, result, lines)

        def boundary(target):
            run(control(target), oracle, "node")
            controls[target] += 1

        previous = None
        for case in plan:
            if previous != case["target"]:
                boundary(case["target"])
                previous = case["target"]
            rows.append(run(case, command, side))
            boundary(case["target"])
    if journal.read_text().splitlines() != prefix:
        raise m.MatrixError(f"trailing {journal_name} audit event")
    return rows, controls


def capture_batches(suite, upstream, binary, messages, vector, run_batch, check_batch, *, oracle=ORACLE):
    """Separate roots per CLI; allow Node-only rechecks but never an unverified shared binary."""
    if (binary is None) != (messages is None):
        raise m.MatrixError(f"{suite} CLI requires both Rust build inputs")
    upstream = upstream.resolve()
    traces = {}
    with tempfile.TemporaryDirectory(prefix=f"rp5l-{suite}-cli-") as tmp:
        root = Path(tmp)
        if binary is not None:
            pinned, build = pin_cli(root, binary, messages)
        packages = m._load_json(BASE / "contracts.json")["upstream"]["packages"]
        entry, node = m._find_cli_bin(upstream), shutil.which("node")
        if not entry or not node or m._package_inventory(upstream) != packages:
            raise m.MatrixError(f"{suite} CLI oracle unavailable or not pinned")
        runs = [([node, str(entry)], dict(side="node", cli_sha256=packages["cli"]["tree_sha256"]))]
        if binary is not None:
            runs.append(([str(pinned)], build))
        for command, source in runs:
            side = source["side"]
            traces[side] = {"schema_version": 1, "source": {**source, "oracle": oracle,
                "server_sha256": packages["server"]["tree_sha256"], "vector_sha256": vector},
                **run_batch(root / side, upstream, command, side)}
            check_batch(traces[side], side, packages)
        if ((binary is not None and m._sha256(pinned) != build["cli_sha256"])
                or m._package_inventory(upstream) != packages):
            raise m.MatrixError(f"{suite} CLI executable or packages changed")
    return traces


def paired_main(suite, description, capture_pair, replay_pair, report_pair):
    parser = argparse.ArgumentParser(description=description)
    sub = parser.add_subparsers(dest="command", required=True)
    probe = sub.add_parser("capture")
    probe.add_argument("--upstream", type=Path, default=m.DEFAULT_UPSTREAM)
    probe.add_argument("--rust-cli", type=Path, required=True)
    probe.add_argument("--cargo-messages", type=Path, required=True)
    compare_cmd = sub.add_parser("report")
    compare_cmd.add_argument("--report", type=Path, default=BASE / f"cli-{suite}-report.json")
    for command in (probe, compare_cmd):
        command.add_argument("--traces-dir", type=Path, default=BASE / "traces")
    args = parser.parse_args()
    try:
        if args.command == "capture":
            traces = capture_pair(args.upstream, args.rust_cli, args.cargo_messages)
            result = replay_pair(traces)
            for side, trace in traces.items():
                m._write_json(args.traces_dir / f"{side}-cli-{suite}.json", trace)
        else:
            result = report_pair(args.traces_dir)
            m._write_json(args.report, result)
        print(m._json_dump(result["summary"]), end="")
        return int(args.command == "report" and result["status"] != "match")
    except (m.MatrixError, OSError, TypeError, ValueError, KeyError) as exc:
        print(f"{suite} parity: {exc if isinstance(exc, m.MatrixError) else type(exc).__name__}", file=sys.stderr)
        return 2


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    for side in ("node", "rust"):
        probe = sub.add_parser("probe-" + side)
        probe.add_argument("--upstream", type=Path, default=m.DEFAULT_UPSTREAM)
        probe.add_argument("--output", type=Path, required=True)
        if side == "rust":
            probe.add_argument("--rust-cli", type=Path, required=True)
            probe.add_argument("--cargo-messages", type=Path, required=True)
    replay = sub.add_parser("report")
    replay.add_argument("--traces-dir", type=Path, default=BASE / "traces")
    replay.add_argument("--report", type=Path, default=BASE / "cli-report.json")
    args = parser.parse_args()
    try:
        if args.command == "report":
            result = report(args.traces_dir)
            m._write_json(args.report, result)
            print(m._json_dump(result["summary"]), end="")
            return 0 if result["status"] == "match" else 1
        trace = capture(args.upstream, getattr(args, "rust_cli", None), getattr(args, "cargo_messages", None))
        m._write_json(args.output, trace)
        print(m._json_dump({"side": trace["source"]["side"], "cases": len(trace["records"])}), end="")
        return 0
    except (m.MatrixError, OSError) as exc:
        print(f"CLI parity error: {exc if isinstance(exc, m.MatrixError) else type(exc).__name__}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
