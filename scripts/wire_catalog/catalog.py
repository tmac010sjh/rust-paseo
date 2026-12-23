#!/usr/bin/env python3
"""Index the exported Paseo wire table, not JSON Schema or a traffic log."""

import argparse
from collections import Counter, defaultdict
import json
from pathlib import Path
import sys

SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS))
from schema_diff.graph import Graph, canonical

SCHEMA = SCRIPTS.parent / "crates/paseo-protocol/src/schema.json"
ROOTS = {
    ("client_to_daemon", "ws"): "ClientMessage",
    ("client_to_daemon", "session"): "ClientSessionMessage",
    ("daemon_to_client", "ws"): "DaemonMessage",
    ("daemon_to_client", "session"): "DaemonSessionMessage",
}
WRAPPERS = {"alias", "optional", "nullable", "default", "prefault", "catch", "pipe"}


def wire_nodes(graph):
    pending = [graph.roots[root] for root in ROOTS.values()]
    seen = set()
    while pending:
        i = pending.pop()
        if i not in seen:
            seen.add(i)
            pending.extend(child for _, child in graph.edges[i])
    return seen


def value_types(graph):
    """Resolve only wrapper chains. Recursion through a value node is fine."""
    resolved = {}
    for i in graph.edges:
        path = set()
        while i not in resolved and graph.nodes[i]["kind"] in WRAPPERS:
            if i in path:
                raise ValueError("wrapper cycle without a value type")
            path.add(i)
            n = graph.nodes[i]
            if n["kind"] == "pipe":
                required = {"attachments": "item", "capabilities": "output"}.get(n["transform"])
                if required and n.get(required) is None:
                    raise ValueError(f"node {i}: missing {required} reference")
            i = n["inner"]
        target = resolved.setdefault(i, graph.nodes[i])
        for wrapper in path:
            resolved[wrapper] = target
    return resolved


def variants(graph):
    messages = {}
    base = value_types(graph)
    for (direction, layer), root in ROOTS.items():
        union = base[graph.roots[root]]
        if (union["kind"] != "union" or union.get("discriminator") != "type"
                or not union["options"]):
            raise ValueError(f"{root}: expected a type-discriminated union")
        for option in union["options"]:
            obj = base[option]
            fields = dict(obj["fields"]) if obj["kind"] == "object" else {}
            if "type" not in fields:
                raise ValueError(f"{root}: missing object discriminator")
            tag = base[fields["type"]]
            if tag["kind"] not in ("literal", "enum") or not tag["values"]:
                raise ValueError(f"{root}: expected literal tags")
            for value in tag["values"]:
                key = (direction, layer, value)
                if not isinstance(value, str) or not value or key in messages:
                    raise ValueError(f"{root}: invalid or duplicate tag")
                messages[key] = option
    return messages


def rank(keys):
    order = {key: i for i, key in enumerate(sorted(set(keys.values())))}
    return {i: order[key] for i, key in keys.items()}


def stable_refs(graph, local, names):
    """Refine equal shapes together; no DFS numbering or recursive expansion.

    Each round can only split a class. Sorting first by its previous rank
    means that at the fixed point even the rank numbers stay unchanged.
    """
    colors = rank({i: canonical([names[i], data]) for i, data in local.items()})
    while True:
        keys = {}
        for i, color in colors.items():
            children = sorted((label, colors[j]) for label, j in graph.edges[i])
            keys[i] = color, tuple(children)
        refined = rank(keys)
        if colors == refined:
            break
        colors = refined
    refs = {i: names[i][0] if names[i] else f"#{color}" for i, color in colors.items()}
    if len(set(refs.values())) != len(set(colors.values())):
        raise ValueError("root name collides with an anonymous type")
    return refs


def input_flags(graph, nodes):
    """Two separate input questions: may a property be absent, may it be null?

    Follow schema.rs parse/transform. Only propagate through wrappers and
    alternatives, not into object members. Start recursive unions at false.
    """
    flags = dict.fromkeys(nodes, (False, False))
    while True:
        changed = False
        for i in nodes:
            n = graph.nodes[i]
            kind = n["kind"]
            absent = n.get("missing", False) or kind in ("undefined", "default", "prefault", "catch")
            null = kind in ("null", "nullable", "unknown", "catch") or None in n.get("values", [])
            if kind in WRAPPERS:
                inner_absent, inner_null = flags[n["inner"]]
                if kind != "pipe" or n["transform"] == "nullish":
                    absent |= inner_absent
                null |= inner_null
                if kind == "pipe" and n["transform"] in ("attachments", "trim_or_null", "capabilities"):
                    absent = null = True
            elif kind == "union" and not n.get("discriminator"):
                null = any(flags[j][1] for j in n["options"])
            elif kind == "intersection":
                null = flags[n["left"]][1] and flags[n["right"]][1]
            if flags[i] != (absent, null):
                flags[i] = absent, null
                changed = True
        if not changed:
            return flags


def index_types(graph, nodes):
    names = defaultdict(list)
    for name, i in sorted(graph.roots.items()):
        names[i].append(name)
    # Graph separates references from data, including record.value vs
    # default.value. Keep declared constraints, never examples or fallback bodies.
    attributes = {"kind", "missing", "discriminator", "values", "integer", "checks",
                  "string_length_unit", "transform", "commands"}
    local = {i: {k: v for k, v in graph.local[i].items() if k in attributes} for i in nodes}
    refs = stable_refs(graph, local, names)
    flags = input_flags(graph, nodes)
    types = {}
    for i, ref in refs.items():
        if ref in types:
            continue
        spec = types[ref] = local[i].copy()
        if len(names[i]) > 1:
            spec["names"] = names[i]
        if spec["kind"] == "object":
            spec["fields"] = {}
        for label, j in graph.edges[i]:
            if label.startswith("field:"):
                optional, nullable = flags[j]
                spec["fields"][label.removeprefix("field:")] = {
                    "ref": refs[j], "optional": optional, "nullable": nullable,
                }
            elif label in ("option", "side"):
                spec.setdefault(label + "s", []).append(refs[j])
            else:
                spec[label] = refs[j]
        for slot in ("options", "sides"):
            if slot in spec:
                spec[slot].sort()
    return types, refs


def identity(key):
    direction, layer, tag = key
    return {"direction": direction, "layer": layer, "type": tag}


def coverage(keys, path):
    hits = Counter()
    unknown = Counter()
    if path is not None:
        try:
            samples = json.loads(path.read_bytes())
        except (OSError, ValueError, RecursionError):
            raise ValueError("cannot read samples as JSON") from None
        if not isinstance(samples, list):
            raise ValueError("expected an array of samples")
        for number, row in enumerate(samples, 1):
            if not isinstance(row, dict) or not all(isinstance(row.get(k), str) and row[k]
                                                   for k in ("direction", "layer", "type")):
                raise ValueError(f"sample {number}: expected direction, layer and type strings")
            direction, layer = row["direction"], row["layer"]
            key = direction, layer, row["type"]
            if key in keys:
                hits[key] += 1
            else:
                # Do not turn untrusted labels into report contents.
                safe_direction = direction if any(d == direction for d, _ in ROOTS) else "unknown"
                safe_layer = layer if any(l == layer for _, l in ROOTS) else "unknown"
                unknown[safe_direction, safe_layer] += 1
    return {
        "samples_supplied": path is not None,
        "observed": [dict(identity(k), count=hits[k]) for k in sorted(hits)],
        "unobserved": [identity(k) for k in sorted(keys - hits.keys())],
        "unknown": [{"direction": d, "layer": l, "count": count}
                    for (d, l), count in sorted(unknown.items())],
    }


def report(schema, samples):
    graph = Graph(schema, None)  # validate all named roots, index only wire types
    nodes = wire_nodes(graph)
    messages = variants(graph)
    types, refs = index_types(graph, nodes)
    return {
        "scope": {"roots": len(graph.roots), "reachable_nodes": len(graph.edges),
                  "wire_nodes": len(nodes), "messages": len(messages),
                  "string_length_unit": graph.unit},
        "catalog": [dict(identity(k), root=ROOTS[k[:2]], ref=refs[i])
                    for k, i in sorted(messages.items())],
        "types": types,
        "coverage": coverage(messages.keys(), samples),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--schema", type=Path, default=SCHEMA, help="exported protocol schema.json")
    parser.add_argument("--samples", type=Path, help="JSON array of direction/layer/type observations")
    args = parser.parse_args()
    try:
        result = report(args.schema, args.samples)
        print(json.dumps(result, sort_keys=True, indent=2, allow_nan=False))
    except (OSError, ValueError, TypeError, KeyError, RecursionError) as error:
        parser.exit(2, f"wire catalog: {error}\n")


if __name__ == "__main__":
    main()
