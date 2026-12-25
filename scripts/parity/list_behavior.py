#!/usr/bin/env python3
"""Paired, read-only CLI list observations against an isolated v0.21 Node oracle."""
from __future__ import annotations

import argparse
from contextlib import contextmanager
import hashlib
import itertools
import json
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import time

if __package__:
    from . import cli_behavior as cli, matrix as m, timeline_behavior as timeline
else:
    import cli_behavior as cli
    import matrix as m
    import timeline_behavior as timeline

BASE = Path(__file__).resolve().parent
IDS = {f"{n}0000000-0000-4000-8000-000000005032": key for n, key in enumerate("FBR", 1)}


def seed(cwd="<project>"):
    histories = []
    for i, (agent_id, key) in enumerate(IDS.items(), 1):
        history = timeline._seed()
        for entry in history["entries"]:
            entry["timestamp"] = entry["timestamp"].replace("T00:", f"T0{i}:")
        agent = history["agent"]
        agent.update(id=agent_id, title=key, cwd=cwd, labels={"fixture": key},
                     createdAt=history["entries"][0]["timestamp"], updatedAt=history["entries"][-1]["timestamp"])
        if key == "B":
            agent["background"] = True
        if key == "R":
            agent["archivedAt"] = "2026-01-01T03:00:09.000Z"
        histories.append(history)
    return histories


@contextmanager
def oracle(root, upstream, empty, *, audit_archive=False):
    root.mkdir(mode=0o700)
    home = root / "node-home" / ".paseo"
    worker = m._node_command(upstream, root)
    if not empty:
        m._write_json(root / "list-seed.json", seed(str(root / "project")))
        with m._isolated_daemon("Node", root, home, [*worker, "--seed-lists"]) as (_, _, first_pid):
            pass
    mode = "--publish-archive" if audit_archive else "--publish-lists"
    with m._isolated_daemon("Node", root, home, [*worker, mode], restart=not empty) as (endpoint, env, pid):
        if not empty and pid == first_pid:
            raise m.MatrixError("expected a restarted list oracle")
        yield home, endpoint, {**env, "PASEO_DISABLE_UPDATE_CHECK": "1"}, pid


AGENT = "00000 10000 01000 00100 00010 00001 11111 11101 11011 10001 10001-G 10001-GA".split()
OTHER = "0000 1000 0100 0010 0001 1111 1110 1101".split()
PLAN = {"ls": AGENT, "agent.ls": AGENT, "project.ls": OTHER, "workspace.ls": OTHER}
SIDES = ("node", "rust")
KEY = {"ls": "id", "agent.ls": "id", "project.ls": "projectId", "workspace.ls": "workspaceId"}


def cases():
    for path, codes in PLAN.items():
        for code in codes:
            bits, _, suffix = code.partition("-")
            flags = [flag for flag, yes in (("--background", bits[4:] == "1"),
                     ("--global", "G" in suffix), ("--all", "A" in suffix)) if yes]
            args = [*path.split("."), *flags]
            args.insert(len(args) if bits[3] == "1" else 0, "--json")
            yield {"id": f"cli-case:{path}:list-{code}", "path": path, "variant": code,
                   "target": "host" if bits[0] == "1" else "home", "cwd": "out" if bits[1] == "1" else "project",
                   "database": "empty" if bits[2] == "1" else "seed", "args": args}


def vector_hash():
    return hashlib.sha256(m._json_dump([list(cases()), seed()]).encode()).hexdigest()


def repeat(case):
    return case["variant"] in ("0000", "00000", "10001")


def run(command, context, cwd, args, target="home"):
    home, endpoint, env, pid = context
    cli.verify_listener(home, endpoint, pid)
    dest = ["--home", str(home)] if target == "home" else ["--host", endpoint]
    try:
        result = subprocess.run([*command, *dest, *args], cwd=cwd, env=env, stdin=subprocess.DEVNULL,
                                capture_output=True, text=True, timeout=20)
    except (OSError, UnicodeError, subprocess.TimeoutExpired):
        raise m.MatrixError("failed to run isolated list CLI") from None
    cli.verify_listener(home, endpoint, pid)
    return result


def success(result):
    if not result.returncode and not result.stderr.strip():
        try:
            return json.loads(result.stdout)
        except ValueError:
            pass
    raise m.MatrixError(f"unrecognized CLI list result (exit {result.returncode})")


# A closed vocabulary for the three fixed histories. Preserve absent vs null,
# field types and true order. Never persist a raw path, ID or diagnostic.
AGENTS = {IDS[row["agent"]["id"]]: row["agent"] for row in seed()}
DATES = [agent[field] for agent in AGENTS.values() for field in ("createdAt", "updatedAt", "archivedAt")
         if field in agent]
FIELDS = {
    "id": list(IDS.values()), "shortId": [key[:7] for key in IDS], "name": ["F", "B", "R", "project", "-"],
    "provider": ["claude"], "thinking": ["auto"], "status": ["closed", "done", "idle"], "cwd": ["<project>"],
    "created": ["<age>"], "createdAt": DATES, "updatedAt": DATES, "lastUserMessageAt": DATES,
    "archivedAt": DATES, "waitingOn": [0], "background": [True, False],
    "labels": [{"fixture": key} for key in IDS.values()] + [{}], "workspaceId": ["W"],
    "projectId": ["P"], "path": ["<project>"], "kind": ["non_git"], "project": ["project"], "isolation": ["local"],
}
ALLOWED = {
    "id": set(FIELDS) - {"path", "projectId", "kind", "project", "isolation"},
    "projectId": {"projectId", "path", "kind", "name"},
    "workspaceId": {"workspaceId", "cwd", "background", "isolation", "name", "project", "status"},
}


def validate_members(path, rows):
    if not isinstance(rows, list):
        raise m.MatrixError("expected list")
    for row in rows:
        if not isinstance(row, dict) or not row.get(KEY[path]):
            raise m.MatrixError("unidentified list member")
        for field, value in row.items():
            if field not in ALLOWED[KEY[path]] or (value is not None and not any(
                    type(value) is type(v) and value == v for v in FIELDS[field])):
                raise m.MatrixError("unreviewed list field or value")


def project(path, rows, cwd, workspace):
    if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
        raise m.MatrixError("invalid list container")
    result = []
    for raw in rows:
        row = dict(raw)
        if "id" in row:
            if not isinstance(row["id"], str) or row["id"] not in IDS:
                raise m.MatrixError("unknown fixture agent")
            row["id"] = IDS[row["id"]]
        for field, expected, alias in (("path", str(cwd), "<project>"), ("cwd", str(cwd), "<project>"),
                                       ("projectId", str(cwd), "P"), ("workspaceId", workspace, "W")):
            if row.get(field) is not None:
                if row[field] != expected:
                    raise m.MatrixError("unexpected fixture binding")
                row[field] = alias
        age = row.get("created")
        if isinstance(age, str) and re.fullmatch(r"just now|\d+ (minutes|hours|days) ago", age):
            row["created"] = "<age>"
        result.append(row)
    validate_members(path, result)
    return result


def controls(node, context, cwd, empty):
    projects, workspaces, agents = [success(run(node, context, cwd, args)) for args in (
        ["--json", "project", "ls"], ["--json", "workspace", "ls"], ["--json", "ls", "--global", "--all"])]
    if empty:
        if (projects, workspaces, agents) != ([], [], []):
            raise m.MatrixError("empty oracle is contaminated")
        return None
    if len(projects) != 1 or len(workspaces) != 1:
        raise m.MatrixError("missing project or workspace control")
    workspace = workspaces[0].get("workspaceId")
    if (not isinstance(workspace, str) or not re.fullmatch("wks_[a-f0-9]{16}", workspace)
            or projects[0].get("path") != str(cwd) or projects[0].get("projectId") != str(cwd)
            or workspaces[0].get("cwd") != str(cwd) or workspaces[0].get("project") != "project"
            or [a.get("id") for a in agents] != list(reversed(IDS))
            or any(a.get("workspaceId") != workspace or a.get("cwd") != str(cwd) or a.get("status") != "closed"
                   or a.get("background") is not (IDS[a["id"]] == "B")
                   or bool(a.get("archivedAt")) != (IDS[a["id"]] == "R") for a in agents)):
        raise m.MatrixError("unbound list oracle control")
    return workspace, [project(path, rows, cwd, workspace) for path, rows in
                       (("project.ls", projects), ("workspace.ls", workspaces), ("ls", agents))]


def observe(case, result, cwd, workspace):
    header = {"id": case["id"], "exit": result.returncode, "code": None}
    if not result.stdout.strip() and result.returncode in (1, 2) and case["variant"][3] == "1":
        if result.returncode == 1 and result.stderr.strip() == "error: unknown option '--json'":
            return {**header, "format": "commander", "members": None}
        if (result.returncode == 2 and result.stderr.startswith("error: unexpected argument '--json' found")
                and "Usage: rust-paseo " + case["path"].replace(".", " ") in result.stderr):
            return {**header, "format": "clap", "members": None}
    return {**header, "format": "json", "members": project(case["path"], success(result), cwd, workspace)}


def capture(upstream, binary, messages):
    upstream = upstream.resolve()
    packages = m._load_json(BASE / "contracts.json")["upstream"]["packages"]
    if m._package_inventory(upstream) != packages:
        raise m.MatrixError("list oracle packages do not match the pinned contract")
    entry = m._find_cli_bin(upstream)
    if not entry or not shutil.which("node"):
        raise m.MatrixError("Node CLI unavailable")
    with tempfile.TemporaryDirectory(prefix="rp5l-lists-") as tmp:
        root = Path(tmp)
        pinned, build = cli.pin_cli(root, binary, messages)
        commands = {"node": [shutil.which("node"), str(entry)], "rust": [str(pinned)]}
        traces = {side: {"schema_version": 1, "records": [], "rechecks": []} for side in SIDES}
        with oracle(root / "seed", upstream, False) as full, oracle(root / "empty", upstream, True) as blank:
            contexts = {"seed": full, "empty": blank}
            node = commands["node"]
            cwd = root / "seed" / "project"
            added = success(run(node, full, cwd, ["--json", "project", "create", str(cwd)]))
            if added.get("path") != str(cwd) or added.get("projectId") != str(cwd):
                raise m.MatrixError("project registration not bound to seed")
            for db in contexts:
                (root / db / "out").mkdir(mode=0o700)

            def snapshot():
                return {db: controls(node, ctx, root / db / "project", db == "empty") for db, ctx in contexts.items()}

            before = snapshot()
            plan = list(cases())
            def record(side, case, phase):
                db = case["database"]
                result = run(commands[side], contexts[db], root / db / case["cwd"], case["args"], case["target"])
                try:
                    row = observe(case, result, root / db / "project", before[db][0] if before[db] else None)
                except m.MatrixError as exc:
                    raise m.MatrixError(f"{side} {case['id']}: {exc}") from None
                traces[side][phase].append(row)

            for case in plan:
                record("node", case, "records")
            if snapshot() != before:
                raise m.MatrixError("list controls drifted before Rust pass")
            for case in plan:
                record("rust", case, "records")
            for case in reversed(plan):
                if repeat(case):
                    for side in reversed(SIDES):
                        record(side, case, "rechecks")
            if snapshot() != before or m._sha256(pinned) != build["cli_sha256"]:
                raise m.MatrixError("list controls or executable drifted")
    if m._package_inventory(upstream) != packages:
        raise m.MatrixError("list oracle packages changed during capture")
    for side, source in (("node", dict(side="node", cli_sha256=packages["cli"]["tree_sha256"])), ("rust", build)):
        source.update(oracle=cli.ORACLE, server_sha256=packages["server"]["tree_sha256"], vector_sha256=vector_hash())
        traces[side]["source"] = source
    return traces


def members(path, row):
    return [obj[KEY[path]] for obj in row["members"]]


def check_oracle(case, row):
    """Bind each successful Node control to the seed, even outside the project."""
    path, variant = case["path"], case["variant"]
    expected = {"project.ls": ["P"], "workspace.ls": ["W"]}.get(path)
    if not expected:
        expected = list("RBF" if variant.endswith("GA") else "BF" if variant[4] == "1" else "F")
    if members(path, row) != expected:
        raise m.MatrixError("missing Node membership witness")
    for obj in row["members"]:
        if obj.get("path" if path == "project.ls" else "cwd") != "<project>" or (
                path == "workspace.ls" and obj.get("project") != "project"):
            raise m.MatrixError("unbound Node member")
        if KEY[path] == "id":
            agent = AGENTS[obj["id"]]
            if (obj.get("status") != agent["lastStatus"] or obj.get("workspaceId") != "W"
                    or obj.get("background") is not agent.get("background", False)
                    or obj.get("shortId") != agent["id"][:7] or obj.get("name") != agent["title"]
                    or any(f not in obj or obj[f] != agent.get(f) for f in ("labels", "createdAt", "updatedAt", "archivedAt"))):
                raise m.MatrixError("unbound Node member")


def check_trace(trace, side, packages):
    if (not isinstance(trace, dict) or set(trace) != {"schema_version", "source", "records", "rechecks"}
            or type(trace["schema_version"]) is not int or trace["schema_version"] != 1):
        raise m.MatrixError("invalid list capture envelope")
    cli.check_source(trace["source"], side, packages, vector_hash())
    plan = list(cases())
    if not isinstance(trace["records"], list) or len(trace["records"]) != len(plan):
        raise m.MatrixError("missing list observations")
    repeated = []
    for case, row in zip(plan, trace["records"], strict=True):
        if (not isinstance(row, dict) or set(row) != {"id", "exit", "format", "code", "members"}
                or row["id"] != case["id"] or row["code"] is not None or type(row["exit"]) is not int):
            raise m.MatrixError("invalid or reordered list observation")
        if repeat(case):
            repeated.append(row)
        path, variant = case["path"], case["variant"]
        if row["exit"]:
            if (variant[3] != "1" or row["members"] is not None or (row["exit"], row["format"]) !=
                    ((1, "commander") if side == "node" else (2, "clap"))):
                raise m.MatrixError("unreviewed list diagnostic")
            continue
        if row["format"] != "json":
            raise m.MatrixError("expected JSON list")
        validate_members(path, row["members"])
        if case["database"] == "empty" and row["members"]:
            raise m.MatrixError("empty oracle returned members")
        if side == "node" and case["database"] == "seed":
            check_oracle(case, row)
    if m._json_dump(trace["rechecks"]) != m._json_dump(repeated[::-1]):
        raise m.MatrixError("reverse list control drift")


def member_index(path, row):
    seen, result = {}, {}
    for obj in row["members"]:
        key = obj[KEY[path]]
        seen[key] = seen.get(key, 0) + 1
        result[key if seen[key] == 1 else f"{key}#{seen[key]}"] = obj
    return result


def delta(path, left, right):
    """Align occurrences, not array offsets: insertion must not imply a reorder."""
    result = {"diagnostics": [key for key in ("exit", "format", "code") if left[key] != right[key]]}
    if left["members"] is None or right["members"] is None:
        return {**result, "comparable": False}

    a, b = member_index(path, left), member_index(path, right)
    common = [k for k in a if k in b]
    fields = {k: sorted(f for f in a[k].keys() | b[k].keys()
                        if f not in a[k] or f not in b[k] or m._json_dump(a[k][f]) != m._json_dump(b[k][f]))
              for k in common}
    return {**result, "comparable": True, "added": [k for k in b if k not in a],
            "removed": [k for k in a if k not in b], "reordered": common != [k for k in b if k in a],
            "fields": {k: v for k, v in fields.items() if v}}


def changed(d):
    return any(v for k, v in d.items() if k != "comparable")


def edges(codes):
    for a, b in itertools.combinations(codes, 2):
        if "-" in a or "-" in b:
            continue
        different = [i for i in range(len(a)) if a[i] != b[i]]
        if len(different) == 1:
            i = different[0]
            yield min(a, b), max(a, b), "ABCDE"[i]
    if "10001-G" in codes:
        yield "10001", "10001-G", "global"
        yield "10001-G", "10001-GA", "all"


def cells(codes):
    return sorted({f"{'ABCDE'[i]}{'ABCDE'[j]}:{code[i]}{code[j]}" for code in codes
                   for i, j in itertools.combinations(range(len(code.partition('-')[0])), 2)})


def tally(ids):
    return {"count": len(ids), "ids": ids}


def graph(path, codes, data):
    observations = data[path]
    relations = []
    for a, b, axis in edges(codes):
        relation = {"from": observations[a]["node"]["id"], "to": observations[b]["node"]["id"],
                    "axis": axis, "state_contrast": axis == "C"}
        for side in SIDES:
            relation[side] = delta(path, observations[a][side], observations[b][side])
        relation["differs"] = relation["node"] != relation["rust"]
        relations.append(relation)
    result = {"edges": relations, "input_cells": tally(cells(codes))}
    for side in SIDES:
        rows = {c: observations[c][side] for c in codes}
        center = rows[codes[0]]
        ok = [c for c in codes if rows[c]["members"] is not None]
        changed_ids = [rows[c]["id"] for c in ok if sorted(members(path, rows[c])) != sorted(members(path, center))]
        comparable = [e for e in relations if e[side]["comparable"]]
        effective = [e for e in comparable if e[side]["added"] or e[side]["removed"]]
        result[side] = {"executed": tally([r["id"] for r in rows.values()]),
                        "parsed": tally([r["id"] for r in rows.values() if r["format"] == "json"]),
                        "lists": tally([rows[c]["id"] for c in ok]), "success_cells": tally(cells(ok)),
                        "membership_vs_center": tally(changed_ids), "comparable_edges": len(comparable),
                        "state_edges_with_change": sum(e["state_contrast"] for e in effective),
                        "same_db_edges_with_change": sum(not e["state_contrast"] for e in effective)}
    return result


def field_deltas(items):
    """Group identical field changes even on samples also missing a member."""
    def kind(obj, key):
        if key not in obj:
            return "absent"
        return {type(None): "null", bool: "boolean", int: "number", str: "string", dict: "object"}[type(obj[key])]

    groups = {}
    for item in items:
        changes = item["changes"].get("fields")
        if not changes:
            continue
        left, right = (member_index(item["path"], item[s]) for s in ("upstream", "rust"))
        for member, fields in changes.items():
            signature = tuple((f, kind(left[member], f), kind(right[member], f)) for f in fields)
            groups.setdefault((member, signature), []).append(item["id"])
    return [{"member": member, "sample_ids": ids,
             "fields": {f: f"{a}->{b}" if a != b else f"{a}:value" for f, a, b in signature}}
            for (member, signature), ids in groups.items()]


def compare(traces, packages):
    for side in SIDES:
        check_trace(traces[side], side, packages)
    items, repairs = [], {}
    data = {path: {} for path in PLAN}
    for case, node, rust in zip(cases(), *(traces[s]["records"] for s in SIDES), strict=True):
        path = case["path"]
        data[path][case["variant"]] = {"node": node, "rust": rust}
        diff = delta(path, node, rust)
        category = "match"
        if changed(diff):
            category = ("parse_changed" if not diff["comparable"] else "members_changed" if diff["added"] or diff["removed"]
                        else "order_changed" if diff["reordered"] else "fields_changed")
        item = {**case, "cli_item_id": "cli:" + path, "category": category, "changes": diff,
                "upstream": node, "rust": rust}
        if category != "match":
            group = "agents" if KEY[path] == "id" else path.split(".")[0]
            rid = "repair:cli-lists:" + group + ":" + category
            item["repair_id"] = rid
            repair = repairs.setdefault(rid, {"id": rid, "item_ids": [], "severity": "high" if category == "members_changed" else "medium",
                "action": {"parse_changed": "Check placement of global --json in both command levels.",
                           "members_changed": "Check background capability negotiation, active scope and archived filters before formatting.",
                           "order_changed": "Compare sort priority and creation-time tie breakers.",
                           "fields_changed": "Restore omitted summary keys; preserve null, false and timestamps."}[category],
                "targets": ["crates/paseo-cli/src/" + f for f in ("args.rs", "execute.rs", "model.rs", "model_tests.rs")]})
            repair["item_ids"].append(case["id"])
        items.append(item)
    paths = {p: graph(p, codes, data) for p, codes in PLAN.items()}
    aliases = [{"variant": code, **{s: delta("ls", data["ls"][code][s], data["agent.ls"][code][s]) for s in SIDES}}
               for code in AGENT]
    summary = {"cases": len(items), "primary_calls": 2 * len(items), "input_cells": sum(len(cells(c)) for c in PLAN.values()),
               "structural_edges": sum(len(p["edges"]) for p in paths.values()), "repair_groups": len(repairs),
               "match": sum(i["category"] == "match" for i in items)}
    for side in SIDES:
        summary[side] = {key: sum(p[side][key]["count"] for p in paths.values())
                         for key in ("executed", "parsed", "lists", "membership_vs_center", "success_cells")}
        summary[side].update({k: sum(p[side][k] for p in paths.values()) for k in
                              ("comparable_edges", "state_edges_with_change", "same_db_edges_with_change")})
    return {"schema_version": 1, "summary": summary, "status": "differences" if repairs else "match",
            "sources": {s: traces[s]["source"] for s in SIDES}, "paths": paths, "alias_edges": aliases,
            "reverse_ids": [row["id"] for row in traces["node"]["rechecks"]],
            "field_deltas": field_deltas(items), "items": items, "repairs": list(repairs.values())}


def report(directory):
    return compare({s: m._load_json(directory / f"{s}-cli-lists.json") for s in SIDES},
                   m._load_json(BASE / "contracts.json")["upstream"]["packages"])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    probe = sub.add_parser("capture")
    probe.add_argument("--upstream", type=Path, default=m.DEFAULT_UPSTREAM)
    probe.add_argument("--rust-cli", type=Path, required=True)
    probe.add_argument("--cargo-messages", type=Path, required=True)
    replay = sub.add_parser("report")
    replay.add_argument("--report", type=Path, default=BASE / "cli-lists-report.json")
    for command in (probe, replay):
        command.add_argument("--traces-dir", type=Path, default=BASE / "traces")
    args = parser.parse_args()
    try:
        if args.command == "capture":
            start = time.monotonic()
            traces = capture(args.upstream, args.rust_cli, args.cargo_messages)
            result = compare(traces, m._load_json(BASE / "contracts.json")["upstream"]["packages"])
            for side in SIDES:
                m._write_json(args.traces_dir / f"{side}-cli-lists.json", traces[side])
            print(f"Captured {result['summary']['cases']} pairs in {time.monotonic()-start:.2f}s")
            return 0
        result = report(args.traces_dir)
        m._write_json(args.report, result)
        print(m._json_dump(result["summary"]), end="")
        return int(result["status"] != "match")
    except (m.MatrixError, OSError, TypeError, KeyError, ValueError) as exc:
        print(f"list parity: {exc if isinstance(exc, m.MatrixError) else type(exc).__name__}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
