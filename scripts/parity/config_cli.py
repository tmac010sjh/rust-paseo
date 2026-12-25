#!/usr/bin/env python3
"""Compare local daemon config commands with no running daemon, one disposable home per case."""
from __future__ import annotations

from collections import Counter
import hashlib
import json
import subprocess

if __package__:
    from . import cli_behavior as cli, matrix as m
else:
    import cli_behavior as cli
    import matrix as m

SIDES = ("node", "rust")
ORACLE = f"stopped-local-config-v{m.UPSTREAM_VERSION}"
REVIEWED = "6f69f803c0acb4dd5a60c51d29c5287bf4248506f957c5302e151c90c6e5ea97"
PREFIX = ["--json", "--home", "<home>", "daemon", "config"]
FLAG = "daemon.autoArchiveAfterMerge"
LIMIT = "daemon.git.maxProcessConcurrency"
TEXT = "daemon.appendSystemPrompt"
LEGACY = "daemon.allowedHosts"
CURRENT = "daemon.hostnames"
NESTED = "daemon.tools.groups.orchestration"


def fixture(name):
    if name == "empty":
        return None
    daemon = {"listen": "127.0.0.1:0", "autoArchiveAfterMerge": False, "git": {"maxProcessConcurrency": 3}}
    if name == "legacy":
        daemon["allowedHosts"] = ["test.invalid"]
    raw = m._json_dump({"version": 1, "daemon": daemon})
    return ("\ufeff" if name == "bom" else "") + raw


def cases():
    def case(verb, variant, args, seed="base"):
        return {"id": f"cli-case:daemon.config.{verb}:{variant}", "path": ["daemon", "config", verb],
                "variant": variant, "args": args, "fixture": seed}

    yield case("get", "empty", [], "empty")
    yield case("get", "empty-field", [FLAG], "empty")
    yield case("get", "root", [])
    yield case("get", "bom", [LIMIT], "bom")
    yield case("get", "legacy-root", [], "legacy")
    yield case("get", "alias", [LEGACY], "legacy")
    yield case("get", "canonical", [CURRENT], "legacy")
    yield case("get", "boolean", [FLAG])
    yield case("get", "integer", [LIMIT])
    yield case("get", "absent", [NESTED])
    yield case("set", "boolean", [FLAG, "true"])
    yield case("set", "integer", [LIMIT, "7"])
    yield case("set", "literal", [TEXT, "true", "--string"])
    yield case("set", "quoted", [TEXT, '"true"'])
    yield case("set", "text", [TEXT, "sample text"])
    yield case("set", "nested", [NESTED, "false"])
    yield case("set", "replace", ["daemon.git", '{"maxProcessesPerSecond":5}'])
    yield case("set", "alias", [LEGACY, '["other.invalid"]'])
    yield case("set", "shadowed", [LEGACY, '["other.invalid"]'], "legacy")
    yield case("set", "wrong-boolean", [FLAG, "true", "--string"])
    yield case("set", "wrong-string", [TEXT, "true"])
    yield case("set", "zero", [LIMIT, "0"])
    yield case("set", "extra", ["daemon.git", '{"extra":false}'])
    yield case("set", "missing-value", [FLAG])
    yield case("unset", "boolean", [FLAG])
    yield case("unset", "leaf", [LIMIT])
    yield case("unset", "parent", ["daemon.git"])
    yield case("unset", "absent", [TEXT])
    yield case("unset", "missing-parent", [NESTED])
    yield case("unset", "alias", [LEGACY], "legacy")
    yield case("unset", "canonical", [CURRENT], "legacy")
    for verb in ("get", "set", "unset"):
        if verb != "get":
            yield case(verb, "missing-path", [])
        for variant, field in (("unknown", "daemon.missing"), ("invalid", "daemon..listen")):
            yield case(verb, variant, [field, "true"] if verb == "set" else [field])


def vector_hash():
    seeds = {c["fixture"]: fixture(c["fixture"]) for c in cases()}
    return hashlib.sha256(m._json_dump([PREFIX, list(cases()), seeds, PREFIX + ["get"]]).encode()).hexdigest()


def configured(case):
    raw = fixture(case["fixture"])
    if raw is None:
        return {}
    data = json.loads(raw.lstrip("\ufeff"))
    daemon = data["daemon"]
    if "allowedHosts" in daemon:
        daemon["hostnames"] = daemon.pop("allowedHosts")
    return data


def saved(case):
    """Expected full-file effects, including normalized aliases and newly created empty parents."""
    data = configured(case)
    daemon = data["daemon"]
    name = case["variant"]
    if case["path"][-1] == "set":
        daemon.update({
            "boolean": {"autoArchiveAfterMerge": True}, "integer": {"git": {"maxProcessConcurrency": 7}},
            "literal": {"appendSystemPrompt": "true"}, "quoted": {"appendSystemPrompt": "true"},
            "text": {"appendSystemPrompt": "sample text"}, "nested": {"tools": {"groups": {"orchestration": False}}},
            "replace": {"git": {"maxProcessesPerSecond": 5}}, "alias": {"hostnames": ["other.invalid"]},
            "shadowed": {"hostnames": ["test.invalid"]},
        }[name])
    elif name == "missing-parent":
        daemon["tools"] = {"groups": {}}
    elif name == "leaf":
        daemon["git"] = {}
    else:
        key = {"boolean": "autoArchiveAfterMerge", "parent": "git", "absent": "appendSystemPrompt",
               "alias": "allowedHosts", "canonical": "hostnames"}[name]
        daemon.pop(key, None)
    return data


def read_result(data, field=None):
    result = {"source": "configured", "path": field, "set": True}
    for key in field.split(".") if field else ():
        if key not in data:
            return {**result, "set": False}
        data = data[key]
    return {**result, "value": data}


ISSUES = {
    "wrong-boolean": "Invalid input: expected boolean, received string",
    "wrong-string": "Invalid input: expected string, received boolean",
    "zero": "Too small: expected number to be >0", "extra": 'Unrecognized key: "extra"',
}
UNSUPPORTED = ("error: unrecognized subcommand 'config'\n\nUsage: rust-paseo daemon [OPTIONS] <COMMAND>\n\n"
               "For more information, try '--help'.\n")


def expected(case, unsupported=False):
    base = {"id": case["id"], "exit": 1, "code": None, "file": "unchanged"}
    if unsupported:
        return {**base, "exit": 2, "outcome": "unsupported", "format": "clap"}
    variant, args = case["variant"], case["args"]
    if variant in ("missing-path", "missing-value"):
        return {**base, "outcome": variant, "format": "commander"}
    if variant in ("invalid", "unknown") or variant in ISSUES:
        if variant == "unknown":
            message = f"Unknown configuration path: {args[0]}. Replace its containing object with JSON for dynamic keys."
        elif variant == "invalid":
            message = f"Invalid configuration path: {args[0]}"
        else:
            message = f"[Config] Invalid config to save:\n  - {args[0]}: {ISSUES[variant]}"
        return {**base, "outcome": "rejected", "format": "json", "code": "UNKNOWN_ERROR", "message": message}
    success = {**base, "exit": 0, "format": "json"}
    if case["path"][-1] == "get":
        return {**success, "outcome": "read", "output": read_result(configured(case), *args)}
    after = saved(case)
    return {**success, "outcome": "saved", "file": "verified-0600", "persisted": after,
            "readback": read_result(after), "output": {"action": "saved", "applied": False,
            "message": "Saved; not applied to a running daemon", "nextCommand": 'paseo daemon start --home "<home>"'}}


def observe(case, side, home, result):
    """Match exact reviewed diagnostics; never save stack traces or run a suggested command."""
    invalid = m.MatrixError(f"unreviewed config CLI output: {case['id']}")
    row = expected(case, side == "rust" and result.stderr == UNSUPPORTED)
    if result.returncode != row["exit"]:
        raise invalid
    if row["exit"] == 0:
        output = row["output"]
        if row["outcome"] == "saved":
            output = {**output, "nextCommand": f"paseo daemon start --home {json.dumps(str(home), ensure_ascii=False)}"}
        if result.stderr or m._json_dump(cli._json_result(result.stdout, invalid)) != m._json_dump(output):
            raise invalid
    elif result.stdout:
        raise invalid
    elif row["format"] == "commander":
        arg = row["outcome"].split("-")[-1]
        if result.stderr != f"error: missing required argument '{arg}'\n":
            raise invalid
    elif row["format"] == "json":
        obj = cli._json_result(result.stderr, invalid)
        err = obj.get("error") if isinstance(obj, dict) else None
        if (not isinstance(err, dict) or set(obj) != {"error"} or set(err) != {"code", "message", "details"}
                or err["code"] != row["code"] or err["message"] != row["message"]
                or not isinstance(err["details"], str) or not err["details"].startswith("Error: " + row["message"] + "\n")):
            raise invalid
    return row


def snapshot(home, decoy):
    path = home / "config.json"
    if (home.is_symlink() or decoy.is_symlink() or set(home.parent.iterdir()) != {home, decoy}
            or any(decoy.iterdir()) or set(home.iterdir()) - {path}
            or path.is_symlink() or (path.exists() and (not path.is_file() or path.stat().st_mode & 0o7777 != 0o600))):
        raise m.MatrixError("config probe left unexpected files or permissions")
    return path.read_bytes() if path.exists() else None


def run_case(root, case, command, side):
    root.mkdir(mode=0o700)
    home, decoy = root / "selected", root / "decoy"
    home.mkdir(mode=0o700)
    decoy.mkdir(mode=0o700)
    env = {"HOME": str(root), "PASEO_HOME": str(decoy), "PASEO_DISABLE_UPDATE_CHECK": "1",
           "PATH": "/usr/bin:/bin", "NO_COLOR": "1", "LANG": "C.UTF-8", "TMPDIR": str(root)}
    seed = fixture(case["fixture"])
    if seed is not None:
        path = home / "config.json"
        path.write_text(seed, encoding="utf-8")
        path.chmod(0o600)
    before = snapshot(home, decoy)

    def run(args):
        argv = [*command, *(str(home) if s == "<home>" else s for s in PREFIX), *args]
        try:
            return subprocess.run(argv, env=env, cwd=root, stdin=subprocess.DEVNULL, text=True,
                                  capture_output=True, timeout=20, check=False)
        except (OSError, UnicodeError, subprocess.TimeoutExpired):
            raise m.MatrixError(f"config CLI failed to run {case['id']}") from None

    row = observe(case, side, home, run([case["path"][-1], *case["args"]]))
    after = snapshot(home, decoy)
    if row["outcome"] == "saved":
        invalid = m.MatrixError(f"config save or readback mismatch: {case['id']}")
        if not after or m._json_dump(cli._json_result(after, invalid)) != m._json_dump(row["persisted"]):
            raise invalid
        control = run(["get"])
        if (control.returncode or control.stderr or snapshot(home, decoy) != after
                or m._json_dump(cli._json_result(control.stdout, invalid)) != m._json_dump(row["readback"])):
            raise invalid
    elif after != before:
        raise m.MatrixError(f"config CLI changed a read-only or rejected fixture: {case['id']}")
    return row


def run_batch(root, upstream, command, side):
    if vector_hash() != REVIEWED:
        raise m.MatrixError("unreviewed config CLI vector")
    root.mkdir(mode=0o700)
    return {"records": [run_case(root / str(i), c, command, side) for i, c in enumerate(cases())]}


def capture(upstream, binary=None, messages=None):
    return cli.capture_batches("config", upstream, binary, messages, vector_hash(), run_batch, check_trace, oracle=ORACLE)


def check_trace(trace, side, packages):
    plan = list(cases())
    if (not isinstance(trace, dict) or set(trace) != {"schema_version", "source", "records"}
            or type(trace["schema_version"]) is not int or trace["schema_version"] != 1
            or not isinstance(trace["records"], list) or len(trace["records"]) != len(plan)):
        raise m.MatrixError("invalid config CLI trace envelope")
    cli.check_source(trace["source"], side, packages, REVIEWED, oracle=ORACLE)
    if vector_hash() != REVIEWED:
        raise m.MatrixError("unreviewed config CLI vector")
    for case, row in zip(plan, trace["records"], strict=True):
        # Canonical JSON keeps false distinct from 0 and missing values distinct from null.
        actual = m._json_dump(row)
        if (actual != m._json_dump(expected(case))
                and (side != "rust" or actual != m._json_dump(expected(case, True)))):
            raise m.MatrixError(f"invalid config CLI observation: {case['id']}")


ACTIONS = {
    "arguments": "Add daemon config get [path], set <path> <value> [--string] and unset <path>. "
                 "Report missing path/value as plain text on stderr with exit 1 even in JSON mode.",
    "get": "Read only the selected local home, tolerate a UTF-8 BOM and return {} for a missing file. "
           "In the configured envelope distinguish set:false (omit value) from a configured false.",
    "set": "Parse values as JSON with text fallback unless --string; create missing parents and replace, "
           "rather than merge, an object at the selected path. Preserve unrelated settings.",
    "unset": "Delete only the selected key. Keep empty parents, including parents created for a missing leaf, "
             "and report saved even if the leaf was absent.",
    "aliases": "Normalize daemon.allowedHosts into hostnames on read and before save. Prefer existing hostnames; "
               "do not redirect legacy path lookups, sets or unsets to the canonical path.",
    "paths": "Validate dotted segments against the schema. Distinguish empty segments from unknown paths, "
             "emit the matching UNKNOWN_ERROR message and exit 1 without changing config.json.",
    "values": "Validate the complete edit before saving. Reject string/boolean confusion, zero concurrency and "
              "unknown git keys with UNKNOWN_ERROR, the field path and reason; leave the original bytes intact.",
}


def repair_group(case, node):
    if node["format"] == "commander":
        return "arguments"
    if node["outcome"] == "rejected":
        return "values" if case["variant"] in ISSUES else "paths"
    if case["fixture"] == "legacy" or case["variant"] == "alias":
        return "aliases"
    return case["path"][-1]


def repair(group):
    action = ACTIONS[group]
    targets = ["crates/paseo-cli/src/args.rs", "crates/paseo-cli/src/execute.rs"]
    if group in ("set", "unset", "aliases"):
        action += (" Use the selected home's atomic config update, keep mode 0600, then verify with a fresh get. "
                   "When stopped report applied:false and the quoted start hint; never execute it.")
    if group not in ("arguments", "paths"):
        targets.append("crates/paseo-storage/src/home.rs")
    return {"id": "repair:cli-config:" + group, "item_ids": [], "action": action,
            "severity": "medium" if group == "arguments" else "high",
            "targets": [*targets, "scripts/tests/test_parity_config_cli.py"]}


def replay(traces):
    if set(traces) != set(SIDES):
        raise m.MatrixError("config CLI comparison requires both captures")
    packages = m._load_json(cli.BASE / "contracts.json")["upstream"]["packages"]
    for side in SIDES:
        check_trace(traces[side], side, packages)
    items, repairs = [], {}
    for case, node, rust in zip(cases(), *(traces[s]["records"] for s in SIDES), strict=True):
        # Unknown diagnostics failed validation above. An absent subcommand is not
        # a successful rejection of an invalid path or value, even on two failures.
        changes = list(m._trace_changes(node, rust))
        item = {**case, "cli_item_id": "cli:" + ".".join(case["path"]), "upstream": node, "rust": rust,
                "category": "unsupported" if changes else "match", "changes": changes}
        if changes:
            group = repair_group(case, node)
            task = repairs.setdefault(group, repair(group))
            task["item_ids"].append(case["id"])
            item["repair_id"] = task["id"]
        items.append(item)
    return {"schema_version": 1, "status": "differences" if repairs else "match", "argv_prefix": PREFIX,
            "summary": {"cases": len(items), "repair_groups": len(repairs),
                        "results": Counter(i["category"] for i in items),
                        "outcomes": {s: Counter(r["outcome"] for r in traces[s]["records"]) for s in SIDES},
                        "readback_controls": {s: sum("readback" in r for r in traces[s]["records"]) for s in SIDES}},
            "sources": {s: traces[s]["source"] for s in SIDES}, "items": items, "repairs": list(repairs.values())}


def report(directory):
    return replay({s: m._load_json(directory / f"{s}-cli-config.json") for s in SIDES})


if __name__ == "__main__":
    raise SystemExit(cli.paired_main("config", __doc__, capture, replay, report))
