#!/usr/bin/env python3
"""Compare inspect and non-following logs against closed, synthetic Agent histories."""
from __future__ import annotations

import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import shutil
import sys
import tempfile

if __package__:
    from . import cli_behavior as cli, list_behavior as lists, matrix as m
else:
    import cli_behavior as cli
    import list_behavior as lists
    import matrix as m

BASE = Path(__file__).resolve().parent
F, B, R = lists.IDS
SEED = lists.seed()
ENTRIES = SEED[0]["entries"]
# The wire projection joins the two assistant fragments and replaces the
# running tool in place. Only exact matches to these synthetic items get IDs.
EVENTS = {e["item"].get("messageId", e["item"].get("callId")): e["item"] for e in ENTRIES}
EVENTS["a1"] = {**EVENTS["a1"], "text": ENTRIES[1]["item"]["text"] + ENTRIES[2]["item"]["text"]}


def cases():
    selectors = [("full", F), ("prefix", F[:7]), ("background", B), ("archived", R),
                 ("absent", cli.ABSENT), ("no-id", None)]
    options = [("tail-0", ["--tail", "0"]), ("tail-2", ["--tail", "2"]), ("bad-tail", ["--tail", "xyz"]),
               ("tail-tools", ["--tail", "2", "--filter", "tools"]), ("bad-since", ["--since", "bad"])]
    options.extend(("filter-" + name, ["--filter", name])
                   for name in ("tools", "text", "errors", "permissions", "bogus"))
    times = [e["timestamp"] for e in ENTRIES] + ["2026-01-01T01:00:09.000Z"]
    options.extend((f"since-{i}", ["--since", t]) for i, t in enumerate(times, 1))
    for command in ("inspect", "logs"):
        variants = [(key, [v] if v else []) for key, v in selectors]
        if command == "logs":
            variants.extend((key, [F, *flags]) for key, flags in options)
        for prefix in ("", "agent."):
            path = prefix + command
            for variant, args in variants:
                yield {"id": f"cli-case:{path}:{variant}", "path": path, "variant": variant,
                       "args": ["--json", *path.split("."), *args]}


def vector_hash():
    return hashlib.sha256(m._json_dump([list(cases()), SEED, EVENTS]).encode()).hexdigest()


def descriptor(key):
    agent = lists.AGENTS[key]
    return {"Id": key, "Name": key, "Provider": "claude", "Model": "-", "Thinking": "auto",
            "Status": "closed", "Archived": key == "R", "ArchivedAt": agent.get("archivedAt"),
            "Mode": "default", "Cwd": "<project>", "CreatedAt": agent["createdAt"], "UpdatedAt": agent["updatedAt"],
            "LastUsage": None, "AvailableModes": [], "PendingPermissions": [], "Worktree": None,
            "ParentAgentId": None, "Capabilities": {"Streaming": False, "Persistence": True,
                                                  "DynamicModes": False, "McpServers": False}}


# Compare diagnostic classes, not arbitrary stderr. Reject transport errors.
DIAGNOSTICS = {
    "no-id": [(1, "commander", None, "missing_id"), (2, "clap", None, "missing_id")],
    "absent": [(1, "plain", None, "not_found"), (1, "json", "AGENT_NOT_FOUND", "not_found")],
    "bad-tail": [(1, "plain", None, "invalid_tail"), (2, "clap", None, "invalid_tail")],
    "bad-since": [(1, "json", "INVALID_TIMESTAMP", "example"), (1, "json", "INVALID_TIMESTAMP", "rfc3339")],
}


def diagnostic(case, result):
    variant = case["variant"]
    text = " ".join(result.stderr.split())
    reasons = DIAGNOSTICS.get(variant, ())
    if variant == "no-id":
        if text == "error: missing required argument 'id'":
            return reasons[0]
        if text.startswith("error: the following required arguments were not provided: <ID> Usage: rust-paseo "
                           + case["path"].replace(".", " ") + " <ID>"):
            return reasons[1]
    if variant == "bad-tail":
        if text == "Error: Invalid --tail value: xyz Usage: --tail <n> (where n is >= 0)":
            return reasons[0]
        if text.startswith("error: invalid value 'xyz' for '--tail <TAIL>': invalid digit found in string"):
            return reasons[1]
    if variant == "absent" and text == f"Error: No agent found matching: {cli.ABSENT} Use `paseo ls` to list available agents":
        return reasons[0]
    if variant in ("absent", "bad-since"):
        try:
            data = json.loads(result.stderr)
        except ValueError:
            data = None
        if variant == "absent" and data == {"error": {"code": "AGENT_NOT_FOUND",
                "message": f"Agent not found: {cli.ABSENT}", "details": 'Use "paseo ls" to list available agents'}}:
            return reasons[1]
        if variant == "bad-since":
            if data == {"error": {"code": "INVALID_TIMESTAMP", "message": "Invalid --since value: bad",
                                  "details": "Use a timestamp such as 2026-01-01T00:00:00Z."}}:
                return reasons[0]
            if data == {"error": {"code": "INVALID_TIMESTAMP",
                                  "message": "Invalid --since value; use an RFC3339 timestamp"}}:
                return reasons[1]
    raise m.MatrixError("unexpected history diagnostic")


def observe(case, result, cwd):
    row = {"id": case["id"], "exit": result.returncode, "format": "json", "code": None}
    if result.returncode:
        rc, fmt, code, reason = diagnostic(case, result)
        if result.returncode != rc or result.stdout.strip():
            raise m.MatrixError("unexpected history exit or output channel")
        return {**row, "format": fmt, "code": code, "reason": reason}
    data = lists.success(result)
    if not isinstance(data, dict):
        raise m.MatrixError("expected history JSON object")
    if case["path"].endswith("inspect"):
        if data.get("Cwd") != str(cwd) or not isinstance(data.get("Id"), str) or data["Id"] not in lists.IDS:
            raise m.MatrixError("inspect outside fixture")
        return {**row, "descriptor": {**data, "Id": lists.IDS[data["Id"]], "Cwd": "<project>"}}
    if (set(data) != {"agentId", "items"} or not isinstance(data["agentId"], str)
            or data["agentId"] not in lists.IDS or not isinstance(data["items"], list)):
        raise m.MatrixError("logs outside fixture")
    by_value = {m._json_dump(v): k for k, v in EVENTS.items()}
    try:
        events = [by_value[m._json_dump(item)] for item in data["items"]]
    except KeyError:
        raise m.MatrixError("unreviewed log event") from None
    return {**row, "agent": lists.IDS[data["agentId"]], "events": events}


def validate(case, row, side):
    if not isinstance(row, dict) or row.get("id") != case["id"] or type(row.get("exit")) is not int:
        raise m.MatrixError("invalid or reordered history sample")
    variant = case["variant"]
    header = {"id", "exit", "format", "code"}
    if variant in DIAGNOSTICS:
        if (set(row) != header | {"reason"} or tuple(row[k] for k in ("exit", "format", "code", "reason"))
                not in DIAGNOSTICS[variant]):
            raise m.MatrixError("invalid history diagnostic")
        return
    if row["exit"] != 0 or row.get("format") != "json" or "code" not in row or row["code"] is not None:
        raise m.MatrixError("invalid history response")
    key = {"background": "B", "archived": "R"}.get(variant, "F")
    if case["path"].endswith("inspect"):
        obj = row.get("descriptor")
        expected = descriptor(key)
        if (set(row) != header | {"descriptor"} or not isinstance(obj, dict) or obj.get("Id") != key
                or obj.get("Cwd") != "<project>" or (side == "node" and set(obj) != set(expected))
                or any(k not in expected or m._json_dump(v) != m._json_dump(expected[k]) for k, v in obj.items())):
            raise m.MatrixError("unbound history descriptor")
    else:
        events = row.get("events")
        if (set(row) != header | {"agent", "events"} or row["agent"] != key or not isinstance(events, list)
                or any(not isinstance(e, str) or e not in EVENTS for e in events)
                or (side == "node" and variant in ("full", "prefix", "background", "archived") and events != list(EVENTS))):
            raise m.MatrixError("unbound history events")


def capture(upstream, binary, messages):
    upstream = upstream.resolve()
    packages = m._load_json(BASE / "contracts.json")["upstream"]["packages"]
    if m._package_inventory(upstream) != packages:
        raise m.MatrixError("history oracle packages do not match contract")
    node = [shutil.which("node"), str(m._find_cli_bin(upstream))]
    traces = {}
    with tempfile.TemporaryDirectory(prefix="rp5l-history-") as tmp:
        root = Path(tmp)
        pinned, build = cli.pin_cli(root, binary, messages)
        with lists.oracle(root / "seed", upstream, False) as ctx:
            cwd = root / "seed" / "project"
            lists.success(lists.run(node, ctx, cwd, ["--json", "project", "create", str(cwd)]))
            before = lists.controls(node, ctx, cwd, False)
            for side, command in (("node", node), ("rust", [str(pinned)])):
                records = []
                for case in cases():
                    try:
                        row = observe(case, lists.run(command, ctx, cwd, case["args"]), cwd)
                        validate(case, row, side)
                    except m.MatrixError as exc:
                        raise m.MatrixError(f"{side} {case['id']}: {exc}") from None
                    records.append(row)
                if lists.controls(node, ctx, cwd, False) != before:
                    raise m.MatrixError("history controls drifted")
                source = build if side == "rust" else dict(side=side, cli_sha256=packages["cli"]["tree_sha256"])
                source.update(oracle=cli.ORACLE, server_sha256=packages["server"]["tree_sha256"], vector_sha256=vector_hash())
                traces[side] = {"schema_version": 1, "source": source, "records": records}
            if m._sha256(pinned) != build["cli_sha256"] or m._package_inventory(upstream) != packages:
                raise m.MatrixError("history executable or packages changed")
    return traces


ACTIONS = {
    "no-id": ("Align the missing <id> exit code and diagnostic renderer with Commander.", "args.rs"),
    "bad-tail": ("Compare --tail validation before clap's usize conversion; preserve the usage hint.", "args.rs"),
    "bad-since": ("Match the invalid --since message and details example, not just INVALID_TIMESTAMP.", "execute.rs"),
    "absent": ("Check command-specific missing Agent output: logs uses plain stderr even in JSON mode.", "execute.rs"),
    "events": ("Check projection, since boundary and filter before tail truncation.", "timeline.rs"),
    "descriptor": ("Restore missing inspect_summary fields, including explicit nulls.", "model.rs"),
}


def compare(traces, packages):
    plan = list(cases())
    for side in lists.SIDES:
        trace = traces[side]
        if (not isinstance(trace, dict) or set(trace) != {"schema_version", "source", "records"}
                or type(trace["schema_version"]) is not int or trace["schema_version"] != 1
                or not isinstance(trace["records"], list) or len(trace["records"]) != len(plan)):
            raise m.MatrixError("invalid history capture envelope")
        cli.check_source(trace["source"], side, packages, vector_hash())
        for case, row in zip(plan, trace["records"], strict=True):
            validate(case, row, side)
    items, repairs, by_id, aliases = [], {}, {}, []
    for case, node, rust in zip(plan, traces["node"]["records"], traces["rust"]["records"], strict=True):
        changes = list(m._trace_changes(node, rust))
        item = {**case, "cli_item_id": "cli:" + case["path"], "upstream": node, "rust": rust,
                "category": "match", "changes": changes}
        if changes:
            group = case["variant"] if node["exit"] else "descriptor" if "descriptor" in node else "events"
            item["category"] = ("events_changed" if group == "events" else "fields_changed" if group == "descriptor"
                                else "parse_changed" if group in ("bad-tail", "no-id") else "diagnostic_changed")
            action, target = ACTIONS[group]
            rid = "repair:cli-history:" + group
            item["repair_id"] = rid
            repair = repairs.setdefault(rid, {"id": rid, "item_ids": [], "action": action,
                "targets": ["crates/paseo-cli/src/" + target, "scripts/tests/test_parity_history_cli.py"],
                "severity": "high" if group in ("descriptor", "events") else "medium"})
            repair["item_ids"].append(case["id"])
        items.append(item)
        by_id[case["id"]] = item
        if case["path"].startswith("agent."):
            base = by_id[case["id"].replace(":agent.", ":")]
            aliases.append({"from": base["id"], "to": item["id"], "different_on": [
                side for side in ("upstream", "rust") if any(change["path"] != "/id"
                    for change in m._trace_changes(base[side], item[side]))]})
    return {"schema_version": 1, "status": "differences" if repairs else "match",
            "summary": {"cases": len(items), "results": Counter(i["category"] for i in items),
                        "repair_groups": len(repairs), "alias_differences": sum(bool(a["different_on"]) for a in aliases)},
            "sources": {s: traces[s]["source"] for s in lists.SIDES}, "event_dictionary": EVENTS,
            "alias_edges": aliases, "items": items, "repairs": list(repairs.values())}


def report(directory):
    return compare({s: m._load_json(directory / f"{s}-cli-history.json") for s in lists.SIDES},
                   m._load_json(BASE / "contracts.json")["upstream"]["packages"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    probe = sub.add_parser("capture")
    probe.add_argument("--upstream", type=Path, default=m.DEFAULT_UPSTREAM)
    probe.add_argument("--rust-cli", type=Path, required=True)
    probe.add_argument("--cargo-messages", type=Path, required=True)
    replay = sub.add_parser("report")
    replay.add_argument("--report", type=Path, default=BASE / "cli-history-report.json")
    for command in (probe, replay):
        command.add_argument("--traces-dir", type=Path, default=BASE / "traces")
    args = parser.parse_args()
    try:
        if args.command == "capture":
            traces = capture(args.upstream, args.rust_cli, args.cargo_messages)
            compare(traces, m._load_json(BASE / "contracts.json")["upstream"]["packages"])
            for side, trace in traces.items():
                m._write_json(args.traces_dir / f"{side}-cli-history.json", trace)
            print(f"Captured {len(traces['node']['records'])} pairs")
            return 0
        result = report(args.traces_dir)
        m._write_json(args.report, result)
        print(m._json_dump(result["summary"]), end="")
        return int(result["status"] != "match")
    except (m.MatrixError, OSError, TypeError, ValueError, KeyError) as exc:
        print(f"history parity: {exc if isinstance(exc, m.MatrixError) else type(exc).__name__}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
