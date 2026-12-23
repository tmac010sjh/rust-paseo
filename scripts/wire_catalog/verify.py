#!/usr/bin/env python3
"""Black-box regression for catalog.py; no services or production state."""

from collections import Counter
from copy import deepcopy
import json
import os
from pathlib import Path
from random import Random
import subprocess
import sys
from tempfile import TemporaryDirectory

CLI = Path(__file__).resolve().with_name("catalog.py")
PROTOCOL = CLI.parents[2] / "crates/paseo-protocol"
SCHEMA = PROTOCOL / "src/schema.json"
GOLDEN = PROTOCOL / "tests/fixtures/golden.json"
CLIENT, DAEMON = "client_to_daemon", "daemon_to_client"
CANARY = "PRIVATE_SAMPLE_DO_NOT_PRINT"


def write(path, value):
    path.write_text(json.dumps(value), encoding="utf-8")
    return path


def run(home, *, schema=None, samples=None, error=None):
    cmd = [sys.executable, "-B", str(CLI)]
    if schema is not None:
        cmd.extend(["--schema", str(schema)])
    if samples is not None:
        cmd.extend(["--samples", str(samples)])
    proc = subprocess.run(cmd, cwd=home, env=dict(os.environ, HOME=str(home)),
                          capture_output=True, timeout=30)
    assert CANARY.encode() not in proc.stdout + proc.stderr, "leaked private sample"
    assert b"Traceback" not in proc.stderr
    if error is not None:
        assert proc.returncode == 2 and not proc.stdout and error.encode() in proc.stderr
    else:
        assert proc.returncode == 0 and not proc.stderr, proc.stderr
    return proc.stdout


def reorder(table):
    """Renumber independently of the production reader, preserving numeric values."""
    result = deepcopy(table)
    nodes = result["nodes"]
    move = list(range(len(nodes)))
    Random(6).shuffle(move)
    result["nodes"] = [None] * len(nodes)
    result["roots"] = {k: move[i] for k, i in reversed(table["roots"].items())}
    for i, n in enumerate(nodes):
        result["nodes"][move[i]] = n
        for slot in ("inner", "element", "key", "left", "right", "item", "output", "catchall"):
            if slot in n:
                n[slot] = move[n[slot]]
        if n["kind"] == "record":
            n["value"] = move[n["value"]]
        if n["kind"] == "intersection":
            n["left"], n["right"] = n["right"], n["left"]
        if "fields" in n:
            n["fields"] = [[k, move[j]] for k, j in reversed(n["fields"])]
        if "options" in n:
            n["options"] = [move[j] for j in reversed(n["options"])]
        if "values" in n:
            n["values"].reverse()
    return result


def key(row):
    return row["direction"], row["layer"], row["type"]


def golden_samples():
    # Separate oracle: take only positive complete WS frames. Explicitly
    # project both levels of each session frame, never serialize input bodies.
    golden = json.loads(GOLDEN.read_bytes())
    manifest = golden["manifest"]
    expected = set()
    for direction, tags, group in (
        (CLIENT, ("ping", "hello", "tunnel_hello", "recording_state", "session"), "client_session_types"),
        (DAEMON, ("pong", "session", "hello.rejected"), "daemon_session_types"),
    ):
        expected.update((direction, "ws", tag) for tag in tags)
        expected.update((direction, "session", tag) for tag in manifest[group])
    samples = []
    for case in golden["fixtures"]:
        direction = {"ClientMessage": CLIENT, "DaemonMessage": DAEMON}.get(case["schema"])
        if direction:
            frame = case["input"]
            samples.append(dict(direction=direction, layer="ws", type=frame["type"]))
            if frame["type"] == "session":
                samples.append(dict(direction=direction, layer="session", type=frame["message"]["type"]))
    assert set(map(key, samples)) == expected
    return samples


def full_table(home, table):
    raw = run(home)
    result = json.loads(raw)
    assert result["scope"] == {"roots": len(table["roots"]), "reachable_nodes": len(table["nodes"]),
                               "wire_nodes": 5442, "messages": 342, "string_length_unit": "utf16"}
    samples = golden_samples()
    counts = Counter(map(key, samples))
    catalog = result["catalog"]
    assert list(map(key, catalog)) == sorted(counts)
    assert Counter(r["root"] for r in catalog) == {
        "ClientMessage": 5, "DaemonMessage": 3, "ClientSessionMessage": 160, "DaemonSessionMessage": 174,
    }
    cov = result["coverage"]
    assert not cov["samples_supplied"] and not cov["observed"] and not cov["unknown"]
    assert list(map(key, cov["unobserved"])) == sorted(counts)
    types = result["types"]
    # Walk the emitted graph, not the input graph. Every link has a target
    # and every published type belongs to at least one message root.
    pending = [row["root"] for row in catalog]
    seen = set()
    while pending:
        ref = pending.pop()
        if ref in seen:
            continue
        seen.add(ref)
        spec = types[ref]
        pending.extend(f["ref"] for f in spec.get("fields", {}).values())
        pending.extend(spec.get("options", []))
        pending.extend(spec.get("sides", []))
        for slot in ("inner", "element", "key", "value", "item", "output", "catchall"):
            if slot in spec:
                pending.append(spec[slot])
    assert seen == types.keys()
    for row in catalog:
        assert row["ref"] in types[row["root"]]["options"]
        fields = types[row["ref"]]["fields"]
        assert types[fields["type"]["ref"]]["values"] == [row["type"]]
        if row["type"] == "session":
            assert fields["message"]["ref"] == row["root"].replace("Message", "SessionMessage")
    for name, field, optional, nullable in (
        ("Hello", "clientId", False, False), ("Hello", "routed", True, False),
        ("AgentBackgroundWorkItem", "description", False, True), ("AgentSessionConfig", "title", True, True),
    ):
        spec = types[name]["fields"][field]
        assert (spec["optional"], spec["nullable"]) == (optional, nullable)
    detail = types["AgentPermissionRequest"]["fields"]["detail"]
    assert types[types[detail["ref"]]["inner"]] == {"kind": "alias", "inner": "AgentPermissionRequestDetail"}
    print(f"PASS complete table: {len(table['roots'])} roots, {len(table['nodes'])} nodes, 342 messages (5+3 WS, 160+174 session)")

    path = write(home / "golden-labels.json", samples)
    observed = run(home, samples=path)
    with_samples = json.loads(observed)
    cov = with_samples["coverage"]
    assert cov["samples_supplied"] and not cov["unknown"] and not cov["unobserved"]
    assert [(key(r), r["count"]) for r in cov["observed"]] == sorted(counts.items())
    assert with_samples["catalog"] == catalog and with_samples["types"] == types
    print(f"PASS explicit golden evidence: {len(samples)} observations, {len(counts)} distinct keys")
    shuffled = write(home / "reordered.json", reorder(table))
    write(path, samples[::-1])
    assert run(home, schema=shuffled, samples=path) == observed
    print("PASS byte-identical report after full node, root, field, option and evidence reorder")


def sample_boundaries(home):
    hit = dict(direction=CLIENT, layer="ws", type="ping", payload={"token": CANARY})
    rows = [hit, hit, dict(hit, direction=DAEMON), dict(hit, layer="session", type=CANARY),
            dict(direction=CANARY, layer=CANARY, type=CANARY)]
    path = write(home / "partial.json", rows)
    cov = json.loads(run(home, samples=path))["coverage"]
    assert cov["observed"] == [dict(direction=CLIENT, layer="ws", type="ping", count=2)]
    assert len(cov["unobserved"]) == 341 and (CLIENT, "session", "ping") in map(key, cov["unobserved"])
    assert cov["unknown"] == [dict(direction=d, layer=l, count=1) for d, l in
                              [(CLIENT, "session"), (DAEMON, "ws"), ("unknown", "unknown")]]
    run(home, samples=write(path, [{"payload": CANARY}]), error="sample 1")
    path.write_text("[" + CANARY, encoding="utf-8")
    run(home, samples=path, error="cannot read samples")
    print("PASS observed/unobserved/unknown isolation, duplicate counts and payload redaction")


def recursion(home):
    table = {
        "string_length_unit": "utf16",
        "roots": {"ClientMessage": 0, "DaemonMessage": 1, "ClientSessionMessage": 1, "DaemonSessionMessage": 1},
        "nodes": [
            {"kind": "alias", "inner": 1},
            {"kind": "union", "discriminator": "type", "options": [2]},
            {"kind": "alias", "inner": 3},
            {"kind": "object", "fields": [["type", 4], ["tree", 6], ["limit", 10], ["fallback", 12]]},
            {"kind": "alias", "inner": 5},
            {"kind": "literal", "values": ["probe", "probe.alt"]},
            {"kind": "object", "fields": [["next", 7], ["parent", 9]]},
            {"kind": "optional", "missing": True, "inner": 8},
            {"kind": "alias", "inner": 6},
            {"kind": "union", "options": [8, 13]},
            {"kind": "default", "value": 9999, "inner": 11},
            {"kind": "number", "example": CANARY},
            {"kind": "catch", "value": {"private": CANARY}, "inner": 11},
            {"kind": "null"},
        ],
    }
    path = home / "recursive.json"
    raw = run(home, schema=write(path, table))
    assert run(home, schema=write(path, reorder(table))) == raw
    report = json.loads(raw)
    types = report["types"]
    assert len(report["catalog"]) == 8
    msg = types[types[report["catalog"][0]["ref"]]["inner"]]["fields"]
    assert msg["limit"]["optional"] and not msg["limit"]["nullable"]
    assert msg["fallback"]["optional"] and msg["fallback"]["nullable"]
    tree = msg["tree"]["ref"]
    fields = types[tree]["fields"]
    assert fields["next"]["optional"] and not fields["next"]["nullable"]
    assert fields["parent"]["nullable"] and not fields["parent"]["optional"]
    alias = types[fields["next"]["ref"]]["inner"]
    assert types[alias] == {"kind": "alias", "inner": tree}
    table["nodes"][8]["inner"] = 7  # nested alias/optional cycle, no intervening object
    run(home, schema=write(path, table), error="wrapper cycle")
    table["nodes"][8]["inner"] = 6
    table["nodes"][5]["values"].append("probe")
    run(home, schema=write(path, table), error="duplicate tag")
    table["nodes"][0]["inner"] = 0
    run(home, schema=write(path, table), error="wrapper cycle")
    print("PASS recursive anonymous types, aliased roots/options/tags, defaults, nulls and invalid discriminators")


def broken_references(home, table):
    path = home / "broken.json"
    bad = deepcopy(table)
    alias = next(n for n in bad["nodes"] if n["kind"] == "alias")
    alias["inner"] = len(bad["nodes"])
    run(home, schema=write(path, bad), error="invalid node reference")
    del alias["inner"]
    run(home, schema=write(path, bad), error="inner")
    bad = deepcopy(table)
    bad["roots"]["DaemonMessage"] = -1
    run(home, schema=write(path, bad), error="invalid node reference")
    del bad["roots"]["DaemonMessage"]
    run(home, schema=write(path, bad), error="DaemonMessage")
    for transform, slot in (("attachments", "item"), ("capabilities", "output")):
        bad = deepcopy(table)
        pipe = next(n for n in bad["nodes"] if n.get("transform") == transform)
        del pipe[slot]
        run(home, schema=write(path, bad), error=f"missing {slot} reference")
    print("PASS bad roots, dangling aliases and missing inner/item/output rejected without partial output")


def main():
    with TemporaryDirectory(prefix="wire-catalog-") as tmp:
        home = Path(tmp)
        table = json.loads(SCHEMA.read_bytes())
        full_table(home, table)
        sample_boundaries(home)
        recursion(home)
        broken_references(home, table)


if __name__ == "__main__":
    main()
