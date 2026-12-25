#!/usr/bin/env python3
"""Replay the usage default action, ls and inspect on v0.21 with no usage sources."""
from __future__ import annotations

from collections import Counter
import hashlib
import json

if __package__:
    from . import cli_behavior as cli, matrix as m, usage_behavior as ws
else:
    import cli_behavior as cli
    import matrix as m
    import usage_behavior as ws

SIDES = ("node", "rust")
TARGETS = ("home", "host")
REPORT, OTHER = "rp5l-report", "rp5l-other"
AGENT, BLANK = ["--agent", cli.ABSENT], ["--agent", ""]
INSPECT = ["inspect", REPORT]
MISSING_AGENT = "option '--agent <id>' argument missing"
MISSING_REPORT = "missing required argument 'report-id'"
CONFLICT = ("--agent cannot be combined with usage inspect. Use usage ls --agent <id> for agent account usage, "
            "or usage inspect <report-id> for an exact report.")
UNSUPPORTED = ("error: unrecognized subcommand 'usage'\n\nUsage: rust-paseo [OPTIONS] <COMMAND>\n\n"
               "For more information, try '--help'.\n")
# Literal argv after 'usage', independent expected outcome and selected value.
# The semantic path is not necessarily a contiguous prefix of the invocation.
PLAN = {
    "usage": {
        "default": ([], "empty_list", None),
        "extra": ([REPORT], "empty_list", None),
        "agent": (AGENT, "agent_missing", cli.ABSENT),
        "blank": (BLANK, "agent_missing", ""),
        "repeat": (AGENT + ["--agent", OTHER], "agent_missing", OTHER),
        "last-blank": (AGENT + BLANK, "agent_missing", ""),
        "missing-agent": (["--agent"], "argument_error", MISSING_AGENT),
    },
    "usage.ls": {
        "default": (["ls"], "empty_list", None),
        "extra": (["ls", REPORT], "empty_list", None),
        "agent": (["ls", *AGENT], "agent_missing", cli.ABSENT),
        "blank": (["ls", *BLANK], "agent_missing", ""),
        "parent": ([*AGENT, "ls"], "agent_missing", cli.ABSENT),
        "blank-parent": ([*BLANK, "ls"], "agent_missing", ""),
        "override": ([*AGENT, "ls", "--agent", OTHER], "agent_missing", OTHER),
        "override-blank": ([*AGENT, "ls", *BLANK], "agent_missing", ""),
        "override-parent-blank": ([*BLANK, "ls", *AGENT], "agent_missing", cli.ABSENT),
        "repeat": (["ls", *AGENT, "--agent", OTHER], "agent_missing", OTHER),
        "equals": (["--agent=" + OTHER, "ls", "--agent=" + cli.ABSENT], "agent_missing", cli.ABSENT),
        "missing-agent": (["ls", "--agent"], "argument_error", MISSING_AGENT),
    },
    "usage.inspect": {
        "report": (INSPECT, "report_missing", REPORT),
        "other": (["inspect", OTHER], "report_missing", OTHER),
        "blank": (["inspect", ""], "report_missing", ""),
        "extra": ([*INSPECT, OTHER], "report_missing", REPORT),
        "separator": (["inspect", "--", OTHER], "report_missing", OTHER),
        "parent": (AGENT + INSPECT, "conflict", None),
        "blank-parent": (BLANK + INSPECT, "conflict", None),
        "after": (INSPECT + AGENT, "conflict", None),
        "between": (["inspect", *AGENT, REPORT], "conflict", None),
        "missing-report": (["inspect"], "argument_error", MISSING_REPORT),
        "parent-missing-report": ([*AGENT, "inspect"], "argument_error", MISSING_REPORT),
        "missing-agent": ([*INSPECT, "--agent"], "argument_error", MISSING_AGENT),
    },
}
REVIEWED = "393ee10a3405ff6ea68959ed706258783cd97d3c642b71b6a2d42d629c317d27"


def cases():
    for target in TARGETS:
        for path, variants in PLAN.items():
            for variant, (args, _, _) in variants.items():
                yield {"id": f"cli-case:{path}:{target}-{variant}", "target": target,
                       "path": path.split("."), "variant": variant, "argv": ["usage", *args]}


def vector_hash():
    vector = [ws.VECTOR, ws.LIST, list(cases()), "usage:default"]
    return hashlib.sha256(m._json_dump(vector).encode()).hexdigest()


def expected(case, unsupported=False):
    _, outcome, value = PLAN[".".join(case["path"])][case["variant"]]
    row = {"id": case["id"], "exit": 1, "format": "json", "code": None, "outcome": outcome,
           "inbound": [], "completions": []}
    if unsupported:
        return {**row, "exit": 2, "format": "clap", "outcome": "unsupported"}
    if outcome == "argument_error":
        return {**row, "format": "commander", "message": value}
    if outcome == "conflict":
        return {**row, "code": "INVALID_OPTIONS", "message": CONFLICT}

    def query(**fields):
        row["inbound"].append({"type": ws.LIST, **fields})
        row["completions"].append({"type": ws.REPLY, "error": ws.list_error(fields)})

    if outcome == "agent_missing":
        query(agentId=value)
        return {**row, "code": "UNKNOWN_ERROR", "message": "Unknown agent: " + value, "details": "<error-stack>"}
    query()
    if outcome == "report_missing":
        query(reportIds=[value])
        return {**row, "code": "REPORT_NOT_FOUND", "message": "Unknown usage report: " + value}
    return {**row, "exit": 0, "output": []}


def observe(case, side, result, lines):
    invalid = m.MatrixError(f"unreviewed usage CLI result or query: {case['id']}")
    row = expected(case, side == "rust" and result.stderr == UNSUPPORTED)
    try:
        # Pino method, handler projection, correlated Session.emit. Each must
        # finish before the next query, even within the same inspect command.
        if len(lines) != 3 * len(row["inbound"]):
            raise invalid
        ws.check_journal([line for i, line in enumerate(lines) if i % 3 != 2], row["inbound"])
        replies = [json.loads(line) for line in lines[2::3]]
        if replies != row["completions"]:
            raise invalid
        row["completions"] = replies
    except (TypeError, ValueError):
        raise invalid from None
    if result.returncode != row["exit"]:
        raise invalid
    if not row["exit"]:
        if result.stderr or cli._json_result(result.stdout, invalid) != []:
            raise invalid
    elif result.stdout:
        raise invalid
    elif row["format"] == "commander":
        if result.stderr != f"error: {row['message']}\n":
            raise invalid
    elif row["format"] == "json":
        data = cli._json_result(result.stderr, invalid)
        if "details" in row:
            error = data.get("error") if isinstance(data, dict) else None
            stack = error.get("details") if isinstance(error, dict) else None
            if not isinstance(stack, str) or not stack.startswith("Error: " + row["message"] + "\n    at "):
                raise invalid
            error["details"] = "<error-stack>"  # Never persist bundle locations or raw stack text.
        if data != {"error": {k: row[k] for k in ("code", "message", "details") if k in row}}:
            raise invalid
    return row


def run_batch(root, upstream, command, side):
    if vector_hash() != REVIEWED:
        raise m.MatrixError("unreviewed usage CLI vector")
    root.mkdir(mode=0o700)
    checks = {c["target"]: c for c in cases() if c["path"] == ["usage"] and c["variant"] == "default"}
    rows, controls = cli.audited_batch(
        root, upstream, command, side, mode="--publish-usage", journal_name="usage-methods",
        plan=cases(), control=checks.__getitem__, observe=observe)
    return {"records": rows, "node_controls": controls}


def capture(upstream, binary=None, messages=None):
    return cli.capture_batches("usage", upstream, binary, messages, vector_hash(), run_batch, check_trace)


def check_trace(trace, side, packages):
    plan = list(cases())
    counts = Counter(c["target"] for c in plan) + Counter(TARGETS)
    if (vector_hash() != REVIEWED or not isinstance(trace, dict)
            or set(trace) != {"schema_version", "source", "records", "node_controls"}
            or m._json_dump(trace["node_controls"]) != m._json_dump(counts)
            or type(trace["schema_version"]) is not int or trace["schema_version"] != 1
            or not isinstance(trace["records"], list) or len(trace["records"]) != len(plan)):
        raise m.MatrixError("invalid usage CLI trace envelope or vector")
    cli.check_source(trace["source"], side, packages, REVIEWED)
    for case, row in zip(plan, trace["records"], strict=True):
        actual = m._json_dump(row)
        if actual != m._json_dump(expected(case)) and (side != "rust" or actual != m._json_dump(expected(case, True))):
            raise m.MatrixError(f"invalid usage CLI observation: {case['id']}")


ACTIONS = {
    "empty_list": "Register usage with a default action as well as ls. Check usageSources, issue one unfiltered "
                  "usage.list_reports.request, and print [] on an empty stream (exit 0). Ignore surplus operands.",
    "agent_missing": "Forward the last --agent, including an empty value, from either side of ls. Preserve the "
                     "typed reply's error in JSON UNKNOWN_ERROR, exit 1. Do not retry unfiltered.",
    "report_missing": "For inspect, read unfiltered first. On a miss, read again with reportIds:[first operand] "
                      "even for an empty ID. Only after both successful empty reads emit REPORT_NOT_FOUND, exit 1.",
    "conflict": "Reject --agent anywhere with usage inspect, including a blank ID. Emit JSON INVALID_OPTIONS "
                "and the ls/inspect guidance before issuing any request, exit 1.",
    "argument_error": "Require a value for --agent and a report-id for inspect before checking option conflicts. "
                      "Emit plain stderr even with --json, exit 1, without a query.",
}


def replay(traces):
    if set(traces) != set(SIDES):
        raise m.MatrixError("usage CLI comparison requires both captures")
    packages = m._load_json(cli.BASE / "contracts.json")["upstream"]["packages"]
    for side in SIDES:
        check_trace(traces[side], side, packages)
    items, repairs = [], {}
    for case, node, rust in zip(cases(), *(traces[s]["records"] for s in SIDES), strict=True):
        changes = list(m._trace_changes(node, rust))
        item = {**case, "cli_item_id": "cli:" + ".".join(case["path"]), "upstream": node, "rust": rust,
                "category": "unsupported" if changes else "match", "changes": changes}
        if changes:
            group = node["outcome"]
            rid = "repair:cli-usage:" + group
            item["repair_id"] = rid
            repairs.setdefault(rid, {"id": rid, "item_ids": [], "action": ACTIONS[group],
                "severity": "medium" if group == "argument_error" else "high",
                "targets": ["crates/paseo-cli/src/args.rs", "crates/paseo-cli/src/execute.rs",
                            "scripts/tests/test_parity_usage_cli.py"]})["item_ids"].append(case["id"])
        items.append(item)
    return {"schema_version": 1, "status": "differences" if repairs else "match",
            "summary": {"cases": len(items), "repair_groups": len(repairs),
                        "paths": Counter(i["cli_item_id"] for i in items),
                        "results": Counter(i["category"] for i in items),
                        "outcomes": {s: Counter(r["outcome"] for r in traces[s]["records"]) for s in SIDES},
                        "queries": {s: Counter(q["type"] for r in traces[s]["records"] for q in r["inbound"])
                                    for s in SIDES},
                        "node_controls": {s: traces[s]["node_controls"] for s in SIDES}},
            "sources": {s: traces[s]["source"] for s in SIDES}, "items": items, "repairs": list(repairs.values())}


def report(directory):
    return replay({s: m._load_json(directory / f"{s}-cli-usage.json") for s in SIDES})


if __name__ == "__main__":
    raise SystemExit(cli.paired_main("usage", __doc__, capture, replay, report))
