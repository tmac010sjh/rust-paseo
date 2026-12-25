#!/usr/bin/env python3
"""Compare terminal ls and missing-target capture against fresh, empty v0.21 daemons."""
from __future__ import annotations

from collections import Counter
import hashlib

if __package__:
    from . import cli_behavior as cli, matrix as m, terminal_behavior as ws
else:
    import cli_behavior as cli
    import matrix as m
    import terminal_behavior as ws

SIDES = ("node", "rust")
TARGETS = ("home", "host")
TERM = "rp5l-terminal"
WORK = "rp5l-workspace"
CWD = "<project>"
REVIEWED = "ad885beaab87dc7bb4480c8ee14b5c58b10720d916063739be5cf9f0f76e4754"
UNSUPPORTED = ("error: unrecognized subcommand 'terminal'\n\nUsage: rust-paseo [OPTIONS] <COMMAND>\n\n"
               "For more information, try '--help'.\n")

# Each expected filter is observed by the real Node handler. In particular,
# --workspace '' and --cwd '' are present, not equivalent to absent options.
LISTS = {
    "default": ([], {"cwd": CWD}),
    "all": (["--all"], {}),
    "cwd": (["--cwd", "."], {"cwd": "."}),
    "blank": (["--cwd", ""], {"cwd": ""}),
    "missing": (["--cwd", cli.ABSENT], {"cwd": cli.ABSENT}),
    "workspace": (["--workspace", WORK], {"workspaceId": WORK}),
    "workspace-cwd": (["--workspace", WORK, "--cwd", "."], {"workspaceId": WORK}),
    "cwd-workspace": (["--cwd", cli.ABSENT, "--workspace", WORK], {"workspaceId": WORK}),
    "empty-workspace": (["--workspace", ""], {"cwd": CWD, "workspaceId": ""}),
    "empty-workspace-cwd": (["--workspace", "", "--cwd", "."], {"cwd": ".", "workspaceId": ""}),
    "repeat-cwd": (["--cwd", ".", "--cwd", cli.ABSENT], {"cwd": cli.ABSENT}),
    "repeat-workspace": (["--workspace", "", "--workspace", WORK], {"workspaceId": WORK}),
}
CAPTURES = {
    "absent": [TERM], "blank-id": [""], "ansi": [TERM, "--ansi"],
    "range": [TERM, "--start", "0", "--end", "2"],
    "tail": [TERM, "--start", "-2", "--end", "-1", "--ansi"],
    "scrollback": [TERM, "--scrollback"], "short": [TERM, "-S", "--start", "bad"],
    "invalid-start": [TERM, "--start", "bad"], "invalid-end": [TERM, "--end", "bad"],
}
# With an empty directory both commands can only list. The worker rejects
# everything else before dispatch, including any attempt to act on a PTY.
LOOKUPS = {
    "kill": {
        "absent": [TERM], "blank-id": [""], "extra": [TERM, "other"], "separator": ["--", TERM],
    },
    "send-keys": {
        "absent": [TERM, "A"], "blank-id": ["", "A"], "blank-keys": [TERM, ""],
        "multiple": [TERM, "A", "B"], "literal": [TERM, "--literal", "A", "B"],
        "short": [TERM, "-l", "A"], "literal-first": ["--literal", TERM, "A"],
        "separator": [TERM, "--", "--sample"],
    },
}
PARSER = {
    "ls": {
        "conflict-cwd": (["--all", "--cwd", "."], "option '--all' cannot be used with option '--cwd <path>'"),
        "conflict-workspace": (["--all", "--workspace", WORK], "option '--all' cannot be used with option '--workspace <id>'"),
        "missing-cwd": (["--cwd"], "option '--cwd <path>' argument missing"),
        "missing-workspace": (["--workspace"], "option '--workspace <id>' argument missing"),
    },
    "capture": {
        "missing-id": ([], "missing required argument 'terminal-id'"),
        "missing-start": ([TERM, "--start"], "option '--start <n>' argument missing"),
        "missing-end": ([TERM, "--end"], "option '--end <n>' argument missing"),
    },
    "kill": {"missing-id": ([], "missing required argument 'terminal-id'")},
    "send-keys": {
        "missing-id": ([], "missing required argument 'terminal-id'"),
        "missing-keys": ([TERM], "missing required argument 'keys'"),
        "literal-no-keys": ([TERM, "--literal"], "missing required argument 'keys'"),
    },
}


def _cases(verbs):
    for target in TARGETS:
        for verb, options in verbs:
            for name, args in {**options, **{k: v[0] for k, v in PARSER[verb].items()}}.items():
                yield {"id": f"cli-case:terminal.{verb}:{target}-{name}", "target": target,
                       "path": ["terminal", verb], "variant": name, "args": list(args)}


def cases():
    yield from _cases((("ls", {k: v[0] for k, v in LISTS.items()}), ("capture", CAPTURES)))


def lookup_cases():
    """Upstream-only until independently recaptured on both sides."""
    plan = list(_cases(LOOKUPS.items()))
    if hashlib.sha256(m._json_dump(plan).encode()).hexdigest() != (
            "d3af10b8e0332680dc77d07bb2b16b597df4639a964303ff50ad8aa0c2e62167"):
        raise m.MatrixError("unreviewed empty terminal lookup vector")
    return plan


def control(target):
    return {"id": "terminal-control", "target": target, "path": ["terminal", "ls"],
            "variant": "all", "args": ["--all"]}


def vector_hash():
    plan = [[control(t) for t in TARGETS], list(cases()), ws.LIST]
    return hashlib.sha256(m._json_dump(plan).encode()).hexdigest()


def expected(case, unsupported=False):
    row = {"id": case["id"], "exit": 1, "format": "json", "code": None, "inbound": []}
    if unsupported:
        return {**row, "exit": 2, "format": "clap", "outcome": "unsupported"}
    verb, variant = case["path"][1], case["variant"]
    if variant in PARSER[verb]:
        return {**row, "format": "commander", "outcome": "argument_error", "message": PARSER[verb][variant][1]}
    if verb == "ls":
        return {**row, "exit": 0, "outcome": "empty_list", "output": [],
                "inbound": [{"type": ws.LIST, **LISTS[variant][1]}]}
    selector = "" if variant == "blank-id" else TERM
    return {**row, "outcome": "terminal_missing", "code": "TERMINAL_NOT_FOUND", "inbound": [{"type": ws.LIST}],
            "message": "No terminal found matching: " + selector,
            "details": "Use `paseo terminal ls --all` to list available terminals."}


def observe(case, side, result, lines):
    """A Pino inbound and its handler projection must form exactly one ordered pair."""
    invalid = m.MatrixError(f"unreviewed terminal CLI result or query: {case['id']}")
    row = expected(case, side == "rust" and result.stderr == UNSUPPORTED)
    if result.returncode != row["exit"]:
        raise invalid
    if row["inbound"]:
        filters = {k: v for k, v in row["inbound"][0].items() if k != "type"}
        if (len(lines) != 2 or lines[0] != ws.LIST
                or m._json_dump(cli._json_result(lines[1], invalid)) != m._json_dump(filters)):
            raise invalid
    elif lines:
        raise invalid
    if row["exit"] == 0:
        if result.stderr or cli._json_result(result.stdout, invalid) != []:
            raise invalid
    elif result.stdout:
        raise invalid
    elif row["format"] == "commander":
        if result.stderr != f"error: {row['message']}\n":
            raise invalid
    elif row["format"] == "json":
        error = {k: row[k] for k in ("code", "message", "details")}
        if cli._json_result(result.stderr, invalid) != {"error": error}:
            raise invalid
    return row


def run_batch(root, upstream, command, side):
    if vector_hash() != REVIEWED:
        raise m.MatrixError("unreviewed terminal CLI vector")
    root.mkdir(mode=0o700)
    rows, controls = cli.audited_batch(
        root, upstream, command, side, mode="--publish-terminals", journal_name="terminal-methods",
        plan=cases(), control=control, observe=observe)
    return {"records": rows, "node_list_controls": controls}


def capture(upstream, binary=None, messages=None):
    return cli.capture_batches("terminals", upstream, binary, messages, vector_hash(), run_batch, check_trace)


def check_trace(trace, side, packages):
    plan = list(cases())
    counts = Counter(c["target"] for c in plan) + Counter(TARGETS)
    if (vector_hash() != REVIEWED or not isinstance(trace, dict)
            or set(trace) != {"schema_version", "source", "records", "node_list_controls"}
            or m._json_dump(trace["node_list_controls"]) != m._json_dump(counts)
            or type(trace["schema_version"]) is not int or trace["schema_version"] != 1
            or not isinstance(trace["records"], list) or len(trace["records"]) != len(plan)):
        raise m.MatrixError("invalid terminal CLI trace envelope or vector")
    cli.check_source(trace["source"], side, packages, REVIEWED)
    for case, row in zip(plan, trace["records"], strict=True):
        actual = m._json_dump(row)
        if actual != m._json_dump(expected(case)) and (side != "rust" or actual != m._json_dump(expected(case, True))):
            raise m.MatrixError(f"invalid terminal CLI observation: {case['id']}")


ACTIONS = {
    "ls-arguments": "Add terminal ls; reject missing --cwd/--workspace values and conflicts with --all before lookup. "
                    "Return plain stderr and exit 1 even with --json.",
    "ls-scope": "Implement terminal ls using list_terminals_request. Default to process cwd, omit it for --all, "
                "preserve explicit blank and relative cwd. Print [] in JSON mode on an empty list.",
    "ls-precedence": "Pass workspaceId even if empty. Only a nonempty --workspace suppresses cwd regardless of option "
                     "order. Retain the last occurrence of repeated options, and keep the default cwd for an empty ID.",
    "capture-arguments": "Add terminal capture <terminal-id> with --start, --end, -S/--scrollback and --ansi. "
                         "Reject missing ID and missing option values on stderr with exit 1 before any query.",
    "capture-lookup": "Resolve the supplied terminal against an unfiltered list before parsing line numbers. "
                      "On an empty directory return TERMINAL_NOT_FOUND with the input and ls --all hint, exit 1. "
                      "Do not send capture_terminal_request or treat its empty payload as success for an unresolved ID.",
}


def repair_group(case, node):
    verb = case["path"][1]
    if node["format"] == "commander":
        return verb + "-arguments"
    if verb == "capture":
        return "capture-lookup"
    return "ls-precedence" if "--workspace" in case["args"] or case["variant"] == "repeat-cwd" else "ls-scope"


def replay(traces):
    if set(traces) != set(SIDES):
        raise m.MatrixError("terminal CLI comparison requires both captures")
    packages = m._load_json(cli.BASE / "contracts.json")["upstream"]["packages"]
    for side in SIDES:
        check_trace(traces[side], side, packages)
    items, repairs = [], {}
    for case, node, rust in zip(cases(), *(traces[s]["records"] for s in SIDES), strict=True):
        changes = list(m._trace_changes(node, rust))
        item = {**case, "cli_item_id": "cli:" + ".".join(case["path"]), "upstream": node, "rust": rust,
                "category": "unsupported" if changes else "match", "changes": changes}
        if changes:
            group = repair_group(case, node)
            rid = "repair:cli-terminals:" + group
            item["repair_id"] = rid
            repairs.setdefault(rid, {"id": rid, "item_ids": [], "action": ACTIONS[group],
                "severity": "medium" if group.endswith("-arguments") else "high",
                "targets": ["crates/paseo-cli/src/args.rs", "crates/paseo-cli/src/execute.rs",
                            "scripts/tests/test_parity_terminal_cli.py"]})["item_ids"].append(case["id"])
        items.append(item)
    return {"schema_version": 1, "status": "differences" if repairs else "match",
            "summary": {"cases": len(items), "repair_groups": len(repairs),
                        "results": Counter(i["category"] for i in items),
                        "outcomes": {s: Counter(r["outcome"] for r in traces[s]["records"]) for s in SIDES},
                        "list_queries": {s: sum(len(r["inbound"]) for r in traces[s]["records"]) for s in SIDES},
                        "node_list_controls": {s: traces[s]["node_list_controls"] for s in SIDES}},
            "sources": {s: traces[s]["source"] for s in SIDES}, "items": items, "repairs": list(repairs.values())}


def report(directory):
    return replay({s: m._load_json(directory / f"{s}-cli-terminals.json") for s in SIDES})


if __name__ == "__main__":
    raise SystemExit(cli.paired_main("terminals", __doc__, capture, replay, report))
