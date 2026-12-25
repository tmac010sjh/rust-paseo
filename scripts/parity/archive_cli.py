#!/usr/bin/env python3
"""Observe archive CLI diagnostics, inbound method order and independent directory readback."""
from __future__ import annotations

from collections import Counter
import hashlib
import itertools
from pathlib import Path
import re
import shutil
import tempfile

if __package__:
    from . import cli_behavior as cli, list_behavior as lists, matrix as m
else:
    import cli_behavior as cli
    import list_behavior as lists
    import matrix as m

BASE = Path(__file__).resolve().parent
IDS = {key: value for value, key in lists.IDS.items()}
LIST, GET, ARCHIVE = "fetch_agents_request", "fetch_agent_request", "archive_agent_request"
CONTROL = {"type": "session", "message": {"type": LIST, "requestId": "archive-control",
           "filter": {"includeArchived": True, "includeBackground": True}}}
INITIAL = {key: agent.get("archivedAt") for key, agent in lists.AGENTS.items()}
ALREADY = "AGENT_ALREADY_ARCHIVED"


def rechecks():
    return [c for c in cli.cases() if c["path"][-1] == "archive"]


def batches():
    # Each combination starts with a *fresh* restart. Only the repeat in each
    # pair deliberately sees the archive performed by the preceding invocation.
    for path, selector, force in itertools.product(("archive", "agent.archive"), ("full", "prefix"), (False, True)):
        batch = []
        for key, phase in (("F", "first"), ("F", "repeat"), ("B", "first"), ("B", "repeat"), ("R", "seed")):
            value = IDS[key] if selector == "full" else IDS[key][:7]
            variant = f"{selector}-{key}-{phase}" + ("-force" if force else "")
            batch.append({"id": f"cli-case:{path}:{variant}", "path": path.split("."), "target": "home",
                          "agent": key, "selector": selector, "phase": phase, "force": force,
                          "args": [value, "--force"] if force else [value]})
        yield batch


def cases():
    return itertools.chain.from_iterable(batches())


def vector_hash():
    data = [lists.seed(), CONTROL, rechecks(), list(batches())]
    return hashlib.sha256(m._json_dump(data).encode()).hexdigest()


def snapshot(payload, empty):
    """Verify the entire closed directory before trusting any archive timestamp."""
    expected = {} if empty else INITIAL
    page = {"nextCursor": None, "prevCursor": None, "hasMore": False, "totalCount": len(expected)}
    invalid = m.MatrixError("unbound archive directory control")
    if (payload.get("requestId") != CONTROL["message"]["requestId"]
            or m._json_dump(payload.get("pageInfo")) != m._json_dump(page)
            or not isinstance(payload.get("entries"), list) or len(payload["entries"]) != len(expected)):
        raise invalid
    state = {}
    for entry in payload["entries"]:
        agent = entry["agent"]
        key = lists.IDS.get(agent["id"])
        stamp = agent.get("archivedAt")
        if (key not in expected or key in state or agent.get("status") != "closed"
                or agent.get("labels") != {"fixture": key} or agent.get("background", False) is not (key == "B")
                or "archivedAt" not in agent or (stamp is not None and (not isinstance(stamp, str)
                or not re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z", stamp)))):
            raise invalid
        state[key] = stamp
    return state


def control(context, journal, previous, empty):
    home, endpoint, _, pid = context
    cli.verify_listener(home, endpoint, pid)
    credential = (home / "local-credential").read_text(encoding="utf-8").strip()
    if not credential:
        raise m.MatrixError("missing archive oracle credential")
    frames = m.capture_ws_trace(f"ws://{endpoint}/ws", [m._probe_hello(credential, background=True), CONTROL],
                                isolated=True)
    message = frames[-1]["message"]["message"]
    # A successful, independently issued query must append exactly its own
    # method. In particular a dead logger cannot prove an empty CLI window.
    if message.get("type") != "fetch_agents_response" or journal.read_text().splitlines() != previous + [LIST]:
        raise m.MatrixError("missing or contaminated archive audit boundary")
    return snapshot(message["payload"], empty)


def fields(case, success, replaced):
    prior = {"first": None, "repeat": "first", "seed": "seed"}[case["phase"]]
    if (not success and (not prior or replaced)) or (replaced and not prior):
        raise m.MatrixError("invalid archive transition")
    current = "replaced" if replaced else prior or "first"
    return {"id": case["id"], "exit": 0 if success else 1, "format": "json", "code": None if success else ALREADY,
            "outcome": "archived" if success else "already_archived", "before": prior, "after": current,
            "reported": current if success else prior}


def observe(case, completed, before, after):
    key = case["agent"]
    prior, current = before[key], after[key]
    invalid = m.MatrixError("archive result does not agree with closed history")
    if (not current or (prior is None) != (case["phase"] == "first") or {**before, key: current} != after
            or (case["phase"] == "seed" and prior != INITIAL["R"])):
        raise invalid
    ident = IDS[key]
    success = completed.returncode == 0
    if success:
        expected = {"agentId": ident, "status": "archived", "archivedAt": current}
        if completed.stderr or cli._json_result(completed.stdout, invalid) != expected:
            raise invalid
    else:
        expected = {"error": {"code": ALREADY, "message": f"Agent {ident[:7]} is already archived",
                              "details": f"Archived at: {prior}"}}
        if completed.returncode != 1 or completed.stdout or cli._json_result(completed.stderr, invalid) != expected:
            raise invalid
    return fields(case, success, prior is not None and current != prior)


def validate(case, row, side):
    invalid = m.MatrixError(f"invalid archive evidence for {case['id']}")
    if not isinstance(row, dict) or not isinstance(row.get("methods"), list) or type(row.get("exit")) is not int:
        raise invalid
    methods = row["methods"]
    result = {k: v for k, v in row.items() if k != "methods"}
    if "phase" not in case:
        cli._check_row(case, result, side)
        if result["outcome"] == "missing_id":
            if methods:
                raise invalid
            return
        expected = [GET] if case["args"][0] == m.missing.ABSENT_UUID else [LIST, GET]
        success = False
    else:
        success = result["exit"] == 0
        if result != fields(case, success, result.get("after") == "replaced"):
            raise invalid
        if side == "node" and (success != (case["phase"] == "first") or result["after"] == "replaced"):
            raise invalid
        expected = [GET] if case["selector"] == "full" else [LIST, GET] if case["agent"] == "B" else [LIST]
    # Lookups are separate evidence from success. A missing target or an
    # already-archived diagnostic must not masquerade as a completed write.
    lookups = methods[:-1] if success else methods
    if ((success and methods[-1:] != [ARCHIVE]) or lookups not in ([GET], [LIST], [GET, LIST], [LIST, GET])
            or (side == "node" and lookups != expected)):
        raise invalid


def run_batch(root, upstream, command, side, batch, empty):
    rows = []
    journal = root / "archive-methods"
    with lists.oracle(root, upstream, empty, audit_archive=True) as ctx:
        before = control(ctx, journal, [], empty)
        if before != ({} if empty else INITIAL):
            raise m.MatrixError("unexpected initial archive state")
        prefix = [LIST]
        for case in batch:
            result = cli.run_case(command, ctx, root / "project", case, case["args"])
            logged = journal.read_text().splitlines()
            if logged[:len(prefix)] != prefix:
                raise m.MatrixError("archive audit prefix changed")
            after = control(ctx, journal, logged, empty)
            row = cli.observe(case, result, root / "project") if empty else observe(case, result, before, after)
            row["methods"] = logged[len(prefix):]
            validate(case, row, side)
            rows.append(row)
            prefix, before = logged + [LIST], after
    if journal.read_text().splitlines() != prefix:
        raise m.MatrixError("trailing archive audit event")
    return rows


def capture(upstream, binary, messages):
    upstream = upstream.resolve()
    packages = m._load_json(BASE / "contracts.json")["upstream"]["packages"]
    entry, node = m._find_cli_bin(upstream), shutil.which("node")
    if not entry or not node or m._package_inventory(upstream) != packages:
        raise m.MatrixError("archive oracle unavailable or not pinned")
    with tempfile.TemporaryDirectory(prefix="rp5l-archive-") as tmp:
        root = Path(tmp)
        pinned, build = cli.pin_cli(root, binary, messages)
        traces = {}
        for side, command in (("node", [node, str(entry)]), ("rust", [str(pinned)])):
            source = build if side == "rust" else dict(side=side, cli_sha256=packages["cli"]["tree_sha256"])
            trace = {"schema_version": 1, "source": {**source, "oracle": cli.ORACLE, "vector_sha256": vector_hash(),
                     "server_sha256": packages["server"]["tree_sha256"]}, "records": []}
            trace["rechecks"] = run_batch(root / side, upstream, command, side, rechecks(), True)
            for i, batch in enumerate(batches()):
                trace["records"].extend(run_batch(root / f"{side}-{i}", upstream, command, side, batch, False))
            traces[side] = trace
        if m._sha256(pinned) != build["cli_sha256"] or m._package_inventory(upstream) != packages:
            raise m.MatrixError("archive executable or packages changed")
    return traces


def compare(traces, packages, cli_report):
    plan, empty = list(cases()), rechecks()
    for side in lists.SIDES:
        trace = traces[side]
        if (not isinstance(trace, dict) or set(trace) != {"schema_version", "source", "records", "rechecks"}
                or type(trace["schema_version"]) is not int or trace["schema_version"] != 1):
            raise m.MatrixError("invalid archive trace envelope")
        cli.check_source(trace["source"], side, packages, vector_hash())
        for field, batch in (("rechecks", empty), ("records", plan)):
            if not isinstance(trace[field], list) or len(trace[field]) != len(batch):
                raise m.MatrixError("incomplete archive evidence")
            for case, row in zip(batch, trace[field], strict=True):
                validate(case, row, side)

    vector = m._load_json(BASE / "requests/agent-missing.json")
    if not m.missing.reviewed(vector):
        raise m.MatrixError("unreviewed missing-Agent vector")
    direct = {r["message"]["agentId"]: "rpc:agent-missing:" + r["message"]["requestId"]
              for r in vector if r["message"]["type"] == ARCHIVE}
    originals = {i["id"]: i for i in cli_report["items"]}
    witnesses, items, repairs = [], [], {}
    lookup_changes, write_changes = [], []
    for case, node, rust in zip(empty, traces["node"]["rechecks"], traces["rust"]["rechecks"], strict=True):
        sample = "cli-case:" + case["id"]
        original = originals.get(sample)
        if (not original or original["arguments"] != case["args"] or original["target"] != "home"
                or any({k: v for k, v in row.items() if k not in ("id", "methods")} != original[peer]
                       for row, peer in ((node, "upstream"), (rust, "rust")))):
            raise m.MatrixError("archive recheck differs from original CLI evidence")
        witness = {"sample_id": sample, "upstream": node["methods"], "rust": rust["methods"]}
        if node["code"]:
            witness["direct_rpc_id"] = direct[case["args"][0]]
        if node["methods"] != rust["methods"]:
            lookup_changes.append(sample)
        witnesses.append(witness)

    for case, node, rust in zip(plan, traces["node"]["records"], traces["rust"]["records"], strict=True):
        sample = case["id"]
        changes = sorted(k for k in node if k != "methods" and node[k] != rust[k])
        if [x for x in node["methods"] if x != ARCHIVE] != [x for x in rust["methods"] if x != ARCHIVE]:
            lookup_changes.append(sample)
        if node["methods"].count(ARCHIVE) != rust["methods"].count(ARCHIVE):
            write_changes.append(sample)
        item = {k: case[k] for k in ("id", "selector", "force", "agent", "phase")}
        item.update(cli_item_id="cli:" + ".".join(case["path"]), upstream=node, rust=rust, changes=changes,
                    category="state_changed" if "after" in changes else "outcome_changed" if changes else "match")
        if changes:
            rid = "repair:cli-archive:already-archived"
            item["repair_id"] = rid
            repairs.setdefault(rid, {"id": rid, "item_ids": [], "severity": "high",
                "action": "After resolving the Agent, reject an existing archivedAt before the running/force check. "
                          "Return exit 1 with AGENT_ALREADY_ARCHIVED, seven-character ID and original timestamp. "
                          "Do not send archive_agent_request, including with --force. Retest both aliases and readback.",
                "targets": ["crates/paseo-cli/src/execute.rs", "crates/paseo-cli/src/model.rs",
                            "scripts/tests/test_parity_archive_cli.py"]})["item_ids"].append(sample)
        items.append(item)
    return {"schema_version": 1, "status": "differences" if repairs or lookup_changes or write_changes else "match",
            "sources": {s: traces[s]["source"] for s in lists.SIDES},
            "same_cli_binary_as_rechecks_origin": {s: traces[s]["source"]["cli_sha256"] ==
                cli_report["sources"][s]["cli_sha256"] for s in lists.SIDES},
            "summary": {"cases": len(items), "rechecks": len(witnesses), "repair_groups": len(repairs),
                        "results": Counter(i["category"] for i in items),
                        "lookup_changes_including_rechecks": len(lookup_changes), "archive_call_changes": len(write_changes),
                        "readback_changes": sum("after" in i["changes"] for i in items)},
            "lookup_changes": lookup_changes, "archive_call_changes": write_changes,
            "rechecks": witnesses, "items": items, "repairs": list(repairs.values())}


def replay(traces, cli_report=None):
    return compare(traces, m._load_json(BASE / "contracts.json")["upstream"]["packages"],
                   cli_report if cli_report is not None else cli.report(BASE / "traces"))


def report(directory, cli_report=None):
    return replay({s: m._load_json(directory / f"{s}-cli-archive.json") for s in lists.SIDES}, cli_report)


def main():
    return cli.paired_main("archive", __doc__, capture, replay, report)


if __name__ == "__main__":
    raise SystemExit(main())
