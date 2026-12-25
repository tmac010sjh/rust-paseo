#!/usr/bin/env python3
"""Compare script ls resolution and stopped snapshots against isolated v0.21 daemons."""
from __future__ import annotations

from collections import Counter
import hashlib
import posixpath

if __package__:
    from . import cli_behavior as cli, matrix as m, script_behavior as ws
else:
    import cli_behavior as cli
    import matrix as m
    import script_behavior as ws

SIDES = ("node", "rust")
TARGETS = ("home", "host")
FETCH = {"type": m.workspace.LIST, "sort": [{"key": "project_id", "direction": "asc"}], "page": {"limit": 200}}
LIST = ws.LIST
UNSUPPORTED = ("error: unrecognized subcommand 'script'\n\nUsage: rust-paseo [OPTIONS] <COMMAND>\n\n"
               "For more information, try '--help'.\n")
SNAPSHOT = ws.SNAPSHOT
A1, A2 = "../registry/A/A1", "../registry/A/A2"
# Expected selection, not inferred from the same options under test. A null ID
# means the one-page directory search must stop before listing any scripts.
SEARCH = {
    "default": ([], None),
    "blank-cwd": (["--cwd", ""], None),
    "absent-cwd": (["--cwd", cli.ABSENT], None),
    "parent": (["--cwd", "../registry/A"], None),
    "child": (["--cwd", A1 + "/child"], None),
    "background-cwd": (["--cwd", "../registry/B/BG"], None),
    "archived-cwd": (["--cwd", "../registry/A/AR"], None),
    "configured-cwd": (["--cwd", A1], "A1"),
    "normalized": (["--cwd", A2 + "/../A1/."], "A1"),
    "empty-cwd": (["--cwd", A2], "A2"),
    "blank-id": (["--workspace", ""], None),
    "blank-id-cwd": (["--workspace", "", "--cwd", A1], "A1"),
    "repeat-cwd": (["--cwd", A1, "--cwd", A2], "A2"),
    "last-blank": (["--workspace", "A2", "--cwd", A1, "--workspace", ""], "A1"),
}
DIRECT = {
    "configured-id": (["--workspace", "A1"], "A1"),
    "empty-id": (["--workspace", "A2"], "A2"),
    "background-id": (["--workspace", "BG"], "BG"),
    "archived-id": (["--workspace", "AR"], "AR"),
    "absent-id": (["--workspace", cli.ABSENT], cli.ABSENT),
    "id-cwd": (["--workspace", "A1", "--cwd", A2], "A1"),
    "cwd-id": (["--cwd", A1, "--workspace", "A2"], "A2"),
    "absent-id-cwd": (["--workspace", cli.ABSENT, "--cwd", A1], cli.ABSENT),
    "repeat-id": (["--workspace", "A1", "--workspace", "A2"], "A2"),
}
PARSER = {"missing-cwd": (["--cwd"], "option '--cwd <path>' argument missing"),
          "missing-id": (["--workspace"], "option '--workspace <workspace-id>' argument missing")}
REVIEWED = "901ab6b7c604aa9b0991bef786abf880501b4a75aeb59d0de5b8209a10453ea0"


def cases():
    for target in TARGETS:
        for variant, (args, _) in {**SEARCH, **DIRECT, **PARSER}.items():
            yield {"id": f"cli-case:script.ls:{target}-{variant}", "target": target,
                   "path": ["script", "ls"], "variant": variant, "args": list(args)}


def vector_hash():
    return hashlib.sha256(m._json_dump([ws.seed(), list(cases()), "configured-cwd", FETCH, LIST]).encode()).hexdigest()


def expected(case, unsupported=False):
    name = case["variant"]
    row = {"id": case["id"], "exit": 1, "format": "json", "code": None, "inbound": []}
    if unsupported:
        return {**row, "exit": 2, "format": "clap", "outcome": "unsupported"}
    if name in PARSER:
        return {**row, "format": "commander", "outcome": "argument_error", "message": PARSER[name][1]}
    if name in SEARCH:
        args, workspace = SEARCH[name]
        row["inbound"].append(FETCH)
        if workspace is None:
            cwd = args[args.index("--cwd") + 1] if "--cwd" in args else ""
            path = posixpath.normpath(posixpath.join("<root>/project", cwd))
            return {**row, "outcome": "directory_missing", "code": "WORKSPACE_NOT_FOUND",
                    "message": "No Paseo workspace found for " + path,
                    "details": "Open the directory in Paseo first, or pass --workspace <workspace-id>."}
    else:
        workspace = DIRECT[name][1]
    row["inbound"].append({"type": LIST, "workspaceId": workspace})
    if workspace == cli.ABSENT:
        return {**row, "outcome": "id_missing", "code": "WORKSPACE_SCRIPT_LIST_FAILED",
                "message": "Failed to list workspace scripts: Workspace not found: " + workspace}
    return {**row, "exit": 0, "outcome": "configured" if workspace == "A1" else "empty_list",
            "output": SNAPSHOT if workspace == "A1" else []}


def observe(case, side, result, lines, root):
    invalid = m.MatrixError(f"unreviewed script ls result or query: {case['id']}")
    row = expected(case, side == "rust" and result.stderr == UNSUPPORTED)
    # The Pino inbound method and the handler's projection are separate witnesses.
    if result.returncode != row["exit"] or len(lines) != 2 * len(row["inbound"]):
        raise invalid
    for idx, request in enumerate(row["inbound"]):
        fields = {k: v for k, v in request.items() if k != "type"}
        if (lines[2 * idx] != request["type"] or
                m._json_dump(cli._json_result(lines[2 * idx + 1], invalid)) != m._json_dump(fields)):
            raise invalid
    if not row["exit"]:
        if result.stderr or m._json_dump(cli._json_result(result.stdout, invalid)) != m._json_dump(row["output"]):
            raise invalid
    elif result.stdout:
        raise invalid
    elif row["format"] == "commander":
        if result.stderr != f"error: {row['message']}\n":
            raise invalid
    elif row["format"] == "json":
        error = {k: row[k] for k in ("code", "message", "details") if k in row}
        error["message"] = error["message"].replace("<root>", str(root))
        if cli._json_result(result.stderr, invalid) != {"error": error}:
            raise invalid
    return row


def run_batch(root, upstream, command, side):
    if vector_hash() != REVIEWED:
        raise m.MatrixError("unreviewed script ls vector")
    root.mkdir(mode=0o700)
    config = ws.prepare(root, root / "node-home" / ".paseo", "Node")
    checks = {c["target"]: c for c in cases() if c["variant"] == "configured-cwd"}
    rows, controls = cli.audited_batch(
        root, upstream, command, side, mode="--publish-scripts", journal_name="script-methods",
        plan=cases(), control=checks.__getitem__, observe=lambda *args: observe(*args, root))
    if m._sha256(config) != ws.seed()["config_sha256"]:
        raise m.MatrixError("modified script config")
    return {"records": rows, "node_controls": controls, "seed": ws.seed()}


def capture(upstream, binary=None, messages=None):
    return cli.capture_batches("scripts", upstream, binary, messages, vector_hash(), run_batch, check_trace)


def check_trace(trace, side, packages):
    plan = list(cases())
    counts = Counter(c["target"] for c in plan) + Counter(TARGETS)
    if (vector_hash() != REVIEWED or not isinstance(trace, dict)
            or set(trace) != {"schema_version", "source", "records", "node_controls", "seed"}
            or m._json_dump(trace["seed"]) != m._json_dump(ws.seed())
            or m._json_dump(trace["node_controls"]) != m._json_dump(counts)
            or type(trace["schema_version"]) is not int or trace["schema_version"] != 1
            or not isinstance(trace["records"], list) or len(trace["records"]) != len(plan)):
        raise m.MatrixError("invalid script CLI trace envelope or vector")
    cli.check_source(trace["source"], side, packages, REVIEWED)
    for case, row in zip(plan, trace["records"], strict=True):
        actual = m._json_dump(row)
        if actual != m._json_dump(expected(case)) and (side != "rust" or actual != m._json_dump(expected(case, True))):
            raise m.MatrixError(f"invalid script CLI observation: {case['id']}")


ACTIONS = {
    "argument_error": "Add script ls. Reject --cwd and --workspace without a value before any RPC; even with "
                      "--json emit plain stderr and exit 1.",
    "directory_missing": "Check workspaceScriptManagement. With no nonempty ID, resolve cwd against process cwd "
                         "and fetch workspaces sorted by project_id asc (limit 200). Match workspaceDirectory exactly. "
                         "When absent, emit WORKSPACE_NOT_FOUND with resolved path and --workspace hint; no list RPC.",
    "id_missing": "A nonempty --workspace bypasses the directory scan, even with a valid cwd. Translate list "
                  "payload.error into WORKSPACE_SCRIPT_LIST_FAILED and exit 1. Do not retry by path.",
    "empty_list": "Send workspace.script.list.request with the selected ID. Explicit IDs take priority over cwd "
                  "and can target background and archived rows absent from the default directory. Last repeated "
                  "option wins. A successful empty scripts array is JSON [] and exit 0.",
    "configured": "For blank --workspace fall back to cwd lookup. Return the entire ordered scripts array, "
                  "including stopped service ports and explicit null proxy, tunnel, health, exit and terminal fields. "
                  "Never start a script to populate the result.",
}


def replay(traces):
    if set(traces) != set(SIDES):
        raise m.MatrixError("script CLI comparison requires both captures")
    packages = m._load_json(cli.BASE / "contracts.json")["upstream"]["packages"]
    for side in SIDES:
        check_trace(traces[side], side, packages)
    items, repairs = [], {}
    for case, node, rust in zip(cases(), *(traces[s]["records"] for s in SIDES), strict=True):
        changes = list(m._trace_changes(node, rust))
        item = {**case, "cli_item_id": "cli:script.ls", "upstream": node, "rust": rust,
                "category": "unsupported" if changes else "match", "changes": changes}
        if changes:
            group = node["outcome"]
            rid = "repair:cli-scripts:" + group
            item["repair_id"] = rid
            repairs.setdefault(rid, {"id": rid, "item_ids": [], "action": ACTIONS[group],
                "severity": "medium" if group == "argument_error" else "high",
                "targets": ["crates/paseo-cli/src/args.rs", "crates/paseo-cli/src/execute.rs",
                            "scripts/tests/test_parity_script_cli.py"]})["item_ids"].append(case["id"])
        items.append(item)
    return {"schema_version": 1, "status": "differences" if repairs else "match", "seed": ws.seed(),
            "summary": {"cases": len(items), "repair_groups": len(repairs),
                        "results": Counter(i["category"] for i in items),
                        "outcomes": {s: Counter(r["outcome"] for r in traces[s]["records"]) for s in SIDES},
                        "queries": {s: Counter(q["type"] for r in traces[s]["records"] for q in r["inbound"])
                                    for s in SIDES},
                        "node_controls": {s: traces[s]["node_controls"] for s in SIDES}},
            "sources": {s: traces[s]["source"] for s in SIDES}, "items": items, "repairs": list(repairs.values())}


def report(directory):
    return replay({s: m._load_json(directory / f"{s}-cli-scripts.json") for s in SIDES})


if __name__ == "__main__":
    raise SystemExit(cli.paired_main("scripts", __doc__, capture, replay, report))
