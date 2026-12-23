#!/usr/bin/env python3
"""Exercise the real offline CLI against the repository table and temporary variants."""

import json
import os
import subprocess
import sys
import tempfile
from copy import deepcopy
from pathlib import Path


HERE = Path(__file__).resolve().parent
SCHEMA = HERE.parents[1] / "crates/paseo-protocol/src/schema.json"
OK, BAD, UNKNOWN = "compatible", "breaking", "unknown"


def write(path, table):
    path.write_text(json.dumps(table, ensure_ascii=False), encoding="utf-8")
    return path


def run(old, new, code, *args):
    cmd = [sys.executable, "-B", HERE / "diff.py", old, new, *args]
    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
    assert proc.returncode == code, (cmd, proc.returncode, proc.stderr, proc.stdout[:800])
    if code == 3:
        assert not proc.stdout and "schema diff:" in proc.stderr and "Traceback" not in proc.stderr
        return proc.stderr
    assert not proc.stderr, proc.stderr
    report = json.loads(proc.stdout)
    assert report["status"] == (OK, BAD, UNKNOWN)[code]
    for direction in ("receive", "send"):
        totals = report["summary"][direction]
        states = [change[direction] for change in report["changes"]]
        assert totals["status"] == (BAD if BAD in states else UNKNOWN if UNKNOWN in states else OK)
        assert all(totals[s] == states.count(s) for s in (OK, BAD, UNKNOWN))
    return report


def expect(report, path, kind, receive, send):
    hits = [c for c in report["changes"] if (c["path"], c["kind"]) == (path, kind)]
    assert len(hits) == 1, (path, kind, hits, report["changes"][:5])
    change = hits[0]
    assert (change["receive"], change["send"]) == (receive, send), change
    return change


def reorder(table):
    """Independent fixture rewrite. In particular leave number defaults alone."""
    copy = deepcopy(table)
    nodes = copy["nodes"]
    nodes.reverse()

    def move(i):
        return len(nodes) - i - 1

    copy["roots"] = {k: move(v) for k, v in reversed(list(copy["roots"].items()))}
    for node in nodes:
        for key in ("inner", "element", "item", "output", "catchall", "key", "left", "right"):
            if key in node:
                node[key] = move(node[key])
        if node["kind"] == "record":
            node["value"] = move(node["value"])
        if node["kind"] == "intersection":
            node["left"], node["right"] = node["right"], node["left"]
        if "fields" in node:
            node["fields"] = [[k, move(v)] for k, v in reversed(node["fields"])]
        if "values" in node:
            node["values"].reverse()
        if "options" in node:
            node["options"] = [move(v) for v in reversed(node["options"])]
    nodes.append({"kind": "alias", "inner": -1})  # unreachable, even the invalid edge is irrelevant
    return copy


def full_table(table):
    baseline = run(SCHEMA, SCHEMA, 0)
    assert not baseline["changes"]
    scope = {"roots": len(table["roots"]), "reachable": len(table["nodes"])}
    assert baseline["scope"] == {"old": scope, "new": scope}
    shuffled = write(Path("reordered.json"), reorder(table))
    assert run(SCHEMA, shuffled, 0) == baseline
    print(f"PASS full self and equivalent reorder: {scope['roots']} roots, {scope['reachable']} nodes")

    changed = deepcopy(table)
    roots, nodes = changed["roots"], changed["nodes"]
    hello = nodes[roots["Hello"]]
    fields = dict(hello["fields"])
    hello["fields"].remove(["clientId", fields["clientId"]])
    hello["fields"].remove(["routed", fields["routed"]])
    hello["fields"].extend([["requiredProbe", fields["clientId"]], ["optionalProbe", fields["routed"]]])
    # Replace just Hello's use of the enum, not all the other shared references.
    enum = deepcopy(nodes[fields["clientType"]])
    enum["values"].remove("cli")
    enum["values"].append("probe")
    hello["fields"].remove(["clientType", fields["clientType"]])
    hello["fields"].append(["clientType", len(nodes)])
    nodes.append(enum)
    producer = nodes[nodes[fields["producer"]]["inner"]]
    server = nodes[dict(producer["fields"])["serverId"]]
    maximum = next(c for c in server["checks"] if c["kind"] == "max_length")
    assert table["string_length_unit"] == "utf16" and maximum["value"] == 256
    maximum["value"] = 128
    client = nodes[roots["ClientMessage"]]
    ping = next(i for i in client["options"] if nodes[dict(nodes[i]["fields"])["type"]]["values"] == ["ping"])
    client["options"].remove(ping)
    client["options"].append(len(nodes))
    nodes.extend([{"kind": "object", "fields": [["type", len(nodes) + 1]]},
                  {"kind": "literal", "values": ["probe"]}])
    roots["Probe"] = roots.pop("LegacyAgentList")
    candidate = write(Path("changed.json"), changed)
    report = run(SCHEMA, candidate, 1)
    assert run(SCHEMA, write(Path("renumbered-change.json"), reorder(changed)), 1) == report
    expect(report, "Probe", "root_added", OK, BAD)
    expect(report, "LegacyAgentList", "root_removed", BAD, OK)
    expect(report, 'ClientMessage[type="ping"]', "variant_removed", BAD, OK)
    expect(report, 'ClientMessage[type="probe"]', "variant_added", OK, BAD)
    for root in ("Hello", 'ClientMessage[type="hello"]'):
        expect(report, root + ".clientId", "field_removed", OK, BAD)
        expect(report, root + ".requiredProbe", "field_added", BAD, OK)
        expect(report, root + ".routed", "field_removed", OK, OK)
        expect(report, root + ".optionalProbe", "field_added", OK, OK)
        assert expect(report, root + ".clientType", "enum_added", OK, BAD)["new"] == "probe"
        assert expect(report, root + ".clientType", "enum_removed", BAD, OK)["old"] == "cli"
        length = expect(report, root + ".producer.serverId", "length", BAD, OK)
        assert length["old"]["max"] == 256 and length["new"] == {"unit": "utf16", "min": 1, "max": 128}
    expect(report, "HelloProducer.serverId", "length", BAD, OK)
    assert len(report["changes"]) == 19, report["changes"]
    print("PASS full controlled additions/removals and stable field paths after renumbering")

    # One shared definition, two root selections and both direction exit policies.
    only = deepcopy(table)
    only["nodes"][fields["clientType"]]["values"].append("probe")
    candidate = write(candidate, only)
    selection = ("--root", "Hello", "--root", "ClientMessage")
    receive = run(SCHEMA, candidate, 0, *selection, "--direction", "receive")
    send = run(SCHEMA, candidate, 1, *selection, "--direction", "send")
    assert receive["changes"] == send["changes"] and len(send["changes"]) == 2
    assert not run(SCHEMA, candidate, 0, "--root", "LegacyAgentList")["changes"]
    assert "unknown roots" in run(SCHEMA, candidate, 3, "--root", "NoSuchRoot")
    print("PASS selected roots, receive/send gates and missing root diagnostic")


def fixture(*nodes, unit="utf16"):
    return {"string_length_unit": unit, "roots": {"R": 0}, "nodes": list(nodes)}


def compare(old, new, code):
    return run(write(Path("a.json"), old), write(Path("b.json"), new), code)


def recursion():
    tree = fixture(
        {"kind": "object", "fields": [["next", 1], ["children", 3], ["a.b", 4], ["again", 4], ["count", 5]]},
        {"kind": "optional", "missing": True, "inner": 2}, {"kind": "alias", "inner": 0},
        {"kind": "record", "key": 7, "value": 2}, {"kind": "enum", "values": [True, 1, "x"]},
        {"kind": "default", "value": 1, "inner": 6}, {"kind": "number"}, {"kind": "string"},
    )
    assert not compare(tree, reorder(tree), 0)["changes"]
    changed = deepcopy(tree)
    changed["nodes"][4]["values"].pop(1)
    report = compare(tree, reorder(changed), 1)
    assert len(report["changes"]) == 2, report["changes"]
    for path in ('R["a.b"]', "R.again"):
        assert type(expect(report, path, "enum_removed", BAD, OK)["old"]) is int
    changed = deepcopy(tree)
    changed["nodes"][5]["value"] = 2
    expect(compare(tree, changed, 2), "R.count", "default", UNKNOWN, UNKNOWN)
    changed["nodes"][3]["value"] = -1
    assert "invalid node reference" in compare(tree, changed, 3)
    print("PASS recursive graph, record edge, shared type, literal identity, default and invalid input")


def boundaries():
    def text(kind, value, unit="utf16"):
        return fixture({"kind": "string", "checks": [{"kind": kind, "value": value}]}, unit=unit)

    emoji = fixture({"kind": "literal", "values": ["😀"]})
    one = text("max_length", 1)
    two = text("max_length", 2)
    point = text("max_length", 1, "unicode_code_points")
    expect(compare(emoji, one, 1), "R", "type", BAD, BAD)
    for allowed in (two, point):
        expect(compare(emoji, allowed, 1), "R", "type", OK, BAD)
    expect(compare(one, two, 1), "R", "length", OK, BAD)
    expect(compare(one, point, 1), "R", "length", OK, BAD)
    expect(compare(two, point, 1), "R", "length", BAD, OK)
    expect(compare(text("min_length", 2), text("min_length", 2, "unicode_code_points"), 1),
           "R", "length", BAD, OK)
    array = fixture({"kind": "array", "element": 1, "checks": [{"kind": "max_length", "value": 1}]},
                    {"kind": "string"})
    assert not compare(array, dict(array, string_length_unit="unicode_code_points"), 0)["changes"]
    old = fixture({"kind": "string", "checks": [{"kind": "pattern", "pattern": "a"}]})
    new = deepcopy(old)
    new["nodes"][0]["checks"][0]["pattern"] = "b"
    expect(compare(old, new, 2), "R", "checks", UNKNOWN, UNKNOWN)
    print("PASS UTF-16 emoji, unit conversions, length bounds, array units and unknown checks")


def presence():
    doc = fixture({"kind": "object", "fields": [["x", 1], ["y", 2], ["z", 3]]},
                  {"kind": "optional", "inner": 2, "missing": True}, {"kind": "string"},
                  {"kind": "nullable", "inner": 2}, {"kind": "never"})
    new = deepcopy(doc)
    new["nodes"][0]["fields"] = [["x", 2], ["y", 1], ["z", 2]]
    report = compare(doc, new, 1)
    expect(report, "R.x", "presence", BAD, OK)
    expect(report, "R.y", "presence", OK, BAD)
    expect(report, "R.z", "nullable", BAD, OK)
    new = deepcopy(doc)
    new["nodes"][0]["fields"].append(["extra", 1])
    expect(compare(doc, new, 0), "R.extra", "field_added", OK, OK)
    doc["nodes"][0]["catchall"] = new["nodes"][0]["catchall"] = 4
    expect(compare(doc, new, 1), "R.extra", "field_added", OK, BAD)
    print("PASS optional vs nullable, ordinary vs strict objects")


def other_constraints():
    number = fixture({"kind": "number", "integer": True,
                      "checks": [{"kind": "greater_than", "value": 0, "inclusive": True}]})
    positive = deepcopy(number)
    positive["nodes"][0]["checks"][0]["inclusive"] = False
    expect(compare(number, positive, 1), "R", "number", BAD, OK)
    positive["nodes"][0]["checks"][0]["value"] = -1
    assert not compare(number, positive, 0)["changes"]

    # A future exporter refinement, an unknown value type, and data behind a
    # pipe must not be silently accepted, or treated as proven wire breaks.
    doc = fixture({"kind": "object", "fields": [["x", 1], ["y", 2], ["z", 3]]},
                  {"kind": "optional", "inner": 4, "missing": True},
                  {"kind": "future", "values": ["a"]},
                  {"kind": "pipe", "transform": "attachments", "inner": 4, "item": 5},
                  {"kind": "unknown"}, {"kind": "enum", "values": ["one"]})
    changed = deepcopy(doc)
    changed["nodes"][1]["refinement"] = "new"
    changed["nodes"][2]["values"].append("b")
    changed["nodes"][5]["values"].append("two")
    report = compare(doc, reorder(changed), 2)
    expect(report, "R.x", "metadata", UNKNOWN, UNKNOWN)
    expect(report, "R.y", "metadata", UNKNOWN, UNKNOWN)
    expect(report, "R.z<item>", "enum_added", UNKNOWN, UNKNOWN)
    print("PASS integer boundaries, future metadata and transformed values")


def main():
    original = SCHEMA.read_bytes()
    with tempfile.TemporaryDirectory(prefix="paseo-schema-diff-") as directory:
        os.environ["HOME"] = directory
        previous = os.getcwd()
        try:
            os.chdir(directory)
            full_table(json.loads(original))
            recursion()
            boundaries()
            presence()
            other_constraints()
        finally:
            os.chdir(previous)
    assert SCHEMA.read_bytes() == original, "input table changed"
    print("PASS schema diff (offline, original schema unchanged)")


if __name__ == "__main__":
    main()
