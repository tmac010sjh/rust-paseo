#!/usr/bin/env python3
"""Compare Host CLI rejection order and inbound reads against isolated, empty v0.21 directories."""
from __future__ import annotations

from collections import Counter
import hashlib

if __package__:
    from . import cli_behavior as cli, matrix as m
else:
    import cli_behavior as cli
    import matrix as m

SIDES = ("node", "rust")
TARGETS = ("home", "host")
LIST = m.hosts.LIST
ABSENT = cli.ABSENT
REVIEWED = "a0d4c1e37c033f9389cdd3ca097691147739dcc24a7f0f9b894643abb926af9d"


def variants():
    # Never supply a connection positional or --connection, even for malformed inputs.
    for verb in ("inspect", "enable", "disable", "rm", "update", "add"):
        yield verb, "missing", []
        if verb != "add":
            yield verb, "absent", [ABSENT]
    for verb in ("update", "add"):
        yield verb, "missing-bad-meta", ["--meta", "bad"]
        yield verb, "missing-value", ([ABSENT] if verb == "update" else []) + ["--meta"]
    yield "update", "options", [ABSENT, "--label", "example", "--meta", "k=1", "--meta", "k=2=3",
                                "--remove-meta", "k", "--replace-identity"]
    for name, value in (("no-equals", "bad"), ("empty-key", "=value"), ("space-key", " =v")):
        yield "update", name, [ABSENT, "--meta", value]
    yield "update", "second-bad", [ABSENT, "--meta", "k=v", "--meta", "bad"]


def cases():
    for target in TARGETS:
        for verb, variant, args in variants():
            yield {"id": f"cli-case:host.{verb}:{target}-{variant}", "path": ["host", verb],
                   "target": target, "variant": variant, "args": args}


def control(target):
    return {"id": "host-control", "target": target, "path": ["host", "ls"], "args": []}


def vector_hash():
    plan = [[control(t) for t in TARGETS], list(cases()), LIST]
    return hashlib.sha256(m._json_dump(plan).encode()).hexdigest()


def diagnostics(case, side):
    """Only these exact stderr shapes are safe to project. A fixed Rust CLI may match Node."""
    verb = case["path"][1]
    variant, args = case["variant"], case["args"]
    base = {"id": case["id"], "exit": 1, "code": None, "format": "commander", "methods": []}
    clap = {**base, "exit": 2, "format": "clap"}
    hint = "\n\nFor more information, try '--help'.\n"
    if variant == "missing-value":
        outcome = "missing_meta_value"
        yield {**base, "outcome": outcome}, "error: option '--meta <key=value>' argument missing\n"
        if side == "rust":
            yield {**clap, "outcome": outcome}, "error: a value is required for '--meta <META>' but none was supplied" + hint
        return
    if variant in ("missing", "missing-bad-meta"):
        name, arg = ("connection", "CONNECTION") if verb == "add" else ("registration-id", "ID")
        outcome = "missing_" + name.replace("-", "_")
        yield {**base, "outcome": outcome}, f"error: missing required argument '{name}'\n"
        if side == "rust" and not args:
            yield {**clap, "outcome": outcome}, (
                f"error: the following required arguments were not provided:\n  <{arg}>\n\n"
                f"Usage: rust-paseo host {verb} <{arg}>" + hint)
    else:
        message = f"Unknown registration {ABSENT}"
        for text in ([message] if side == "node" else [message, "Unknown host registration"]):
            error = {"code": "host_unknown", "message": text}
            yield {**base, **error, "format": "json", "outcome": "unknown_registration", "methods": [LIST]}, {"error": error}
    if side == "rust" and variant in ("missing-bad-meta", "no-equals", "empty-key", "space-key", "second-bad"):
        reason = "key must not be empty" if "=" in args[-1] else "expected key=value"
        yield {**clap, "outcome": "invalid_meta_syntax"}, (
            f"error: invalid value '{args[-1]}' for '--meta <META>': {reason}" + hint)


def observe(case, side, result, methods):
    invalid = m.MatrixError(f"unreviewed host CLI result or RPC sequence: {case['id']}")
    for row, expected in diagnostics(case, side):
        if result.returncode != row["exit"] or result.stdout or methods != row["methods"]:
            continue
        actual = cli._json_result(result.stderr, invalid) if row["format"] == "json" else result.stderr
        if actual == expected:
            return row
    raise invalid


def check_empty(result, methods):
    # Each boundary must independently produce one inbound LIST. A dead
    # logger cannot prove that a parser error made no daemon requests.
    invalid = m.MatrixError("host control did not read an empty directory exactly once")
    if result.returncode or result.stderr or methods != [LIST] or cli._json_result(result.stdout, invalid) != []:
        raise invalid


def run_batch(root, upstream, command, side):
    if vector_hash() != REVIEWED:
        raise m.MatrixError("unreviewed host CLI vector")
    root.mkdir(mode=0o700)
    home = root / "node-home" / ".paseo"
    worker = [*m._node_command(upstream, root), "--publish-hosts"]
    journal = root / "host-methods"
    rows, prefix, controls = [], [], Counter()
    with m._isolated_daemon("Node", root, home, worker) as (endpoint, env, pid):
        ctx = (home, endpoint, {**env, "PASEO_DISABLE_UPDATE_CHECK": "1"}, pid)

        def run(case):
            result = cli.run_case(command, ctx, root / "project", case, case["args"])
            logged = journal.read_text().splitlines()
            if logged[:len(prefix)] != prefix:
                raise m.MatrixError("host audit prefix changed")
            methods = logged[len(prefix):]
            prefix.extend(methods)
            return result, methods

        def boundary(target):
            check_empty(*run(control(target)))
            controls[target] += 1

        previous = None
        for case in cases():
            if previous != case["target"]:
                boundary(case["target"])
                previous = case["target"]
            rows.append(observe(case, side, *run(case)))
            boundary(case["target"])
    if journal.read_text().splitlines() != prefix:
        raise m.MatrixError("trailing host audit event")
    return {"records": rows, "empty_list_controls": controls}


def capture(upstream, binary=None, messages=None):
    return cli.capture_batches("host", upstream, binary, messages, vector_hash(), run_batch, check_trace)


def check_trace(trace, side, packages):
    plan = list(cases())
    counts = Counter(c["target"] for c in plan) + Counter(TARGETS)
    if (not isinstance(trace, dict) or set(trace) != {"schema_version", "source", "records", "empty_list_controls"}
            or m._json_dump(trace["empty_list_controls"]) != m._json_dump(counts)
            or type(trace["schema_version"]) is not int or trace["schema_version"] != 1
            or not isinstance(trace["records"], list) or len(trace["records"]) != len(plan)):
        raise m.MatrixError("invalid host CLI trace envelope")
    cli.check_source(trace["source"], side, packages, vector_hash())
    for case, row in zip(plan, trace["records"], strict=True):
        if (not isinstance(row, dict) or type(row.get("exit")) is not int
                or not any(row == expected for expected, _ in diagnostics(case, side))):
            raise m.MatrixError(f"invalid host CLI observation for {case['id']}")


ACTIONS = {
    "argument": ("Match missing 'connection' (add) and 'registration-id' (other verbs) diagnostics; "
                 "exit 1 without a directory lookup.", ["args.rs"]),
    "meta-value": ("Reject --meta with no following value as a missing option argument before any lookup. "
                   "Use the --meta <key=value> hint and exit 1.", ["args.rs"]),
    "meta-before-argument": ("Collect raw Host --meta values and report the missing positional first. "
                             "Do not change key/value parsing for unrelated commands.", ["args.rs"]),
    "lookup": ("For host update with a registration ID, resolve it before validating supplied --meta values. "
               "On an empty list return host_unknown with the ID, without sending hosts.update.request. "
               "Test repeated --meta and empty or whitespace keys separately on existing hosts before changing syntax.",
               ["args.rs", "execute.rs"]),
    "message": ("Preserve exit 1 and host_unknown but include the supplied synthetic registration ID in "
                "'Unknown registration <id>' after the list lookup. Do not include connection details.", ["execute.rs"]),
}


def repair_group(case, node, rust):
    if node["methods"] != rust["methods"]:
        return "lookup"
    if node["outcome"] != rust["outcome"]:
        return "meta-before-argument"
    if node["code"]:
        return "message"
    return "meta-value" if case["variant"] == "missing-value" else "argument"


def replay(traces):
    if set(traces) != set(SIDES):
        raise m.MatrixError("host CLI comparison requires both captures")
    packages = m._load_json(cli.BASE / "contracts.json")["upstream"]["packages"]
    for side in SIDES:
        check_trace(traces[side], side, packages)
    items, repairs = [], {}
    for case, node, rust in zip(cases(), *(traces[s]["records"] for s in SIDES), strict=True):
        changes = sorted(k for k in node.keys() | rust.keys() if node.get(k) != rust.get(k))
        category = "outcome_changed" if "outcome" in changes else "diagnostic_only" if changes else "match"
        item = {**case, "cli_item_id": "cli:" + ".".join(case["path"]), "upstream": node, "rust": rust,
                "category": category, "changes": changes}
        if changes:
            group = repair_group(case, node, rust)
            action, targets = ACTIONS[group]
            rid = "repair:cli-hosts:" + group
            item["repair_id"] = rid
            repairs.setdefault(rid, {"id": rid, "item_ids": [], "action": action,
                "severity": "high" if category == "outcome_changed" else "medium",
                "targets": ["crates/paseo-cli/src/" + t for t in targets] +
                           ["scripts/tests/test_parity_host_cli.py"]})["item_ids"].append(case["id"])
        items.append(item)
    return {"schema_version": 1, "status": "differences" if repairs else "match",
            "summary": {"cases": len(items), "repair_groups": len(repairs),
                        "results": Counter(i["category"] for i in items),
                        "lookups": {k: sum(len(i[k]["methods"]) for i in items) for k in ("upstream", "rust")},
                        "lookup_changes": sum("methods" in i["changes"] for i in items)},
            "sources": {s: traces[s]["source"] for s in SIDES}, "items": items, "repairs": list(repairs.values())}


def report(directory):
    return replay({s: m._load_json(directory / f"{s}-cli-hosts.json") for s in SIDES})


if __name__ == "__main__":
    raise SystemExit(cli.paired_main("hosts", __doc__, capture, replay, report))
