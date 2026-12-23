#!/usr/bin/env python3
"""Compare an old and a new paseo-protocol schema.json, entirely offline."""

import argparse
import json
import math
import re
import sys
from collections import Counter
from dataclasses import dataclass, field

from graph import Graph, canonical, match_graphs


OK, BREAK, UNKNOWN = "compatible", "breaking", "unknown"
WIDEN, NARROW = (OK, BREAK), (BREAK, OK)  # old -> new, new -> old
DIRECTIONS = ("receive", "send")
FINITE = {"enum", "literal"}
LENGTH = {"min_length", "max_length"}
NUMERIC = {"greater_than", "less_than", "safeint"}


def field_path(path, name):
    if re.fullmatch(r"[a-zA-Z_][a-zA-Z_0-9]*", name):
        return f"{path}.{name}" if path else name
    return f"{path}[{canonical(name)}]"


@dataclass
class Surface:
    index: int
    presence: str = "required"
    nullable: bool = False
    defaults: list = field(default_factory=list)
    extensions: list = field(default_factory=list)


def surface(graph, index):
    """Separate absence (an object property) from null (a JSON value)."""
    result = Surface(index)
    seen = set()
    while True:
        if result.index in seen:
            raise ValueError("wrapper cycle without a value type")
        seen.add(result.index)
        node = graph.nodes[result.index]
        kind = node["kind"]
        if result.presence == "required":
            if node.get("missing") or kind == "undefined":
                result.presence = "optional"
            elif kind in ("default", "prefault", "catch") or node.get("transform") in (
                "attachments", "trim_or_null", "nullish"
            ):
                result.presence = "defaulted"
        if kind in ("default", "prefault"):
            result.defaults.append((kind, node["value"]))
        elif kind == "nullable":
            result.nullable = True
        elif kind not in ("alias", "optional"):
            return result
        known = {"kind", "missing"}
        if kind in ("default", "prefault"):
            known.add("value")
        extra = {k: v for k, v in graph.local[result.index].items() if k not in known}
        if extra:
            result.extensions.append((kind, extra))
        result.index = node["inner"]


def extras(graph, node):
    if node.get("catchall") is None:
        return "strip"
    child = graph.nodes[node["catchall"]]
    return {"never": "reject", "unknown": "passthrough"}.get(child["kind"], "typed")


def accepts_extra(receiver):
    return {"reject": BREAK, "typed": UNKNOWN}.get(receiver, OK)


def length_range(graph, node):
    checks = node.get("checks", [])
    return {
        "min": max((c["value"] for c in checks if c["kind"] == "min_length"), default=0),
        "max": min((c["value"] for c in checks if c["kind"] == "max_length"), default=None),
        "unit": graph.unit if node["kind"] == "string" else "elements",
    }


def length_fits(source, target):
    low, high = source["min"], source["max"]
    if high is not None and high < low:
        return UNKNOWN
    # For k code points, any UTF-16 length from k to 2*k is possible.
    # ASCII achieves the opposite extrema in both conversions.
    if source["unit"] != target["unit"]:
        if source["unit"] == "utf16":
            low = (low + 1) // 2
        elif high is not None:
            high *= 2
    if low < target["min"] or (target["max"] is not None and (high is None or high > target["max"])):
        return BREAK
    return OK


def number_range(node):
    integer = node.get("integer", False)
    # Store the upper bound negated, so larger (value, exclusive) always wins.
    limit = 2**53 - 1 if integer else math.inf
    bounds = [(-limit, False), (-limit, False)]
    for check in node.get("checks", []):
        if check["kind"] not in ("greater_than", "less_than"):
            continue
        upper = check["kind"] == "less_than"
        value = -check["value"] if upper else check["value"]
        exclusive = not check.get("inclusive", False)
        if integer:
            value = math.floor(value) + 1 if exclusive else math.ceil(value)
            exclusive = False
        bounds[upper] = max(bounds[upper], (value, exclusive))
    return integer, *bounds


def number_fits(source, target):
    integer, lo, hi = source
    if lo[0] > -hi[0] or (lo[0] == -hi[0] and (lo[1] or hi[1])):
        return UNKNOWN
    if not integer and target[0] and (lo[0] != -hi[0] or lo[0] % 1):
        return BREAK
    return OK if lo >= target[1] and hi >= target[2] else BREAK


def finite_to_string(values, graph, node):
    if any(c["kind"] not in LENGTH for c in node.get("checks", [])):
        return UNKNOWN
    limits = length_range(graph, node)
    for value in values:
        if not isinstance(value, str):
            return BREAK
        size = len(value.encode("utf-16-le")) // 2 if graph.unit == "utf16" else len(value)
        if size < limits["min"] or (limits["max"] is not None and size > limits["max"]):
            return BREAK
    return OK


class Diff:
    def __init__(self, old, new):
        self.old, self.new = old, new
        self.changes = []
        self.active = set()
        match_graphs(old, new)

    def emit(self, path, kind, old, new, receive=UNKNOWN, send=UNKNOWN):
        self.changes.append(dict(path=path, kind=kind, old=old, new=new, receive=receive, send=send))

    def run(self):
        a, b = self.old.roots, self.new.roots
        for root in sorted(a.keys() | b.keys()):
            path = field_path("", root)
            if root not in a:
                self.emit(path, "root_added", None, root, *WIDEN)
            elif root not in b:
                self.emit(path, "root_removed", root, None, *NARROW)
            else:
                self.walk(path, a[root], b[root])
        return self.changes

    def walk(self, path, i, j, *, field=False, uncertain=False):
        if self.old.color[i] == self.new.color[j]:
            return
        start = len(self.changes)
        a, b = surface(self.old, i), surface(self.new, j)
        if field and a.presence != b.presence:
            receive = BREAK if a.presence == "optional" and b.presence == "required" else OK
            send = BREAK if b.presence == "optional" and a.presence == "required" else OK
            self.emit(path, "presence", a.presence, b.presence, receive, send)
        if a.nullable != b.nullable:
            self.emit(path, "nullable", a.nullable, b.nullable, *(WIDEN if b.nullable else NARROW))
        if canonical(a.defaults) != canonical(b.defaults):
            self.emit(path, "default", a.defaults, b.defaults)
        if canonical(a.extensions) != canonical(b.extensions):
            self.emit(path, "metadata", a.extensions, b.extensions)
        # Guard the unwrapped pair: a recursive field may still change its
        # presence. Keep siblings and other roots free to report their paths.
        pair = (a.index, b.index)
        if pair not in self.active and self.old.color[a.index] != self.new.color[b.index]:
            self.active.add(pair)
            self.compare(path, a.index, b.index)
            self.active.remove(pair)
        if uncertain:
            # We can locate a change under a transform or overlapping union,
            # but cannot prove which values actually reach or leave that branch.
            for change in self.changes[start:]:
                change["receive"] = change["send"] = UNKNOWN

    def compare(self, path, i, j):
        a, b = self.old.nodes[i], self.new.nodes[j]
        k, other = a["kind"], b["kind"]
        if k in FINITE and other in FINITE:
            before = {canonical(v): v for v in a["values"]}
            after = {canonical(v): v for v in b["values"]}
            for key in sorted(before.keys() - after.keys()):
                self.emit(path, "enum_removed", before[key], None, *NARROW)
            for key in sorted(after.keys() - before.keys()):
                self.emit(path, "enum_added", None, after[key], *WIDEN)
        elif k != other:
            receive = send = UNKNOWN
            if other == "unknown" or k in ("never", "undefined"):
                receive, send = WIDEN
            elif k == "unknown" or other in ("never", "undefined"):
                receive, send = NARROW
            elif k in FINITE and other == "string":
                receive, send = finite_to_string(a["values"], self.new, b), BREAK
            elif other in FINITE and k == "string":
                receive, send = BREAK, finite_to_string(b["values"], self.old, a)
            elif {k, other} <= {"string", "boolean", "number", "null", "array", "object"}:
                receive = send = BREAK
            self.emit(path, "type", k, other, receive, send)
            return
        elif k == "object":
            self.objects(path, a, b)
        elif k == "union":
            self.unions(path, a, b)
        elif k == "array":
            self.walk(path + "[]", a["element"], b["element"])
        elif k == "record":
            for slot in ("key", "value"):
                self.walk(path + "{" + slot + "}", a[slot], b[slot])
        elif k == "intersection":
            # Align one unchanged side before diagnosing a changed intersection.
            left, right = b["left"], b["right"]
            if (self.old.color[a["left"]] == self.new.color[right] or
                    self.old.color[a["right"]] == self.new.color[left]):
                left, right = right, left
            self.walk(path + "<left>", a["left"], left, uncertain=True)
            self.walk(path + "<right>", a["right"], right, uncertain=True)
        elif k in ("pipe", "catch"):
            for slot in ("inner", "item", "output"):
                suffix = "" if slot == "inner" else f"<{slot}>"
                if slot in a and slot in b:
                    self.walk(path + suffix, a[slot], b[slot], uncertain=True)
                elif slot in a or slot in b:
                    self.emit(path + suffix, "reference", slot in a, slot in b)
        self.constraints(path, a, b)
        # Don't drop new exporter attributes, or compare raw node numbers.
        handled = {"kind", "checks"}
        if k in FINITE:
            handled.add("values")
        if k == "union":
            handled.add("discriminator")
        if k == "number":
            handled.add("integer")
        if k == "string":
            handled.add("string_length_unit")
        before = {key: v for key, v in self.old.local[i].items() if key not in handled}
        after = {key: v for key, v in self.new.local[j].items() if key not in handled}
        if canonical(before) != canonical(after):
            self.emit(path, "metadata", before, after)

    def objects(self, path, a, b):
        left, right = dict(a["fields"]), dict(b["fields"])
        old_extra, new_extra = extras(self.old, a), extras(self.new, b)
        for name in sorted(left.keys() | right.keys()):
            child = field_path(path, name)
            if name in left and name in right:
                self.walk(child, left[name], right[name], field=True)
                continue
            added = name in right
            graph, index, extra = ((self.new, right[name], old_extra) if added else
                                   (self.old, left[name], new_extra))
            presence = surface(graph, index).presence
            omitted = BREAK if presence == "required" else OK
            if omitted == OK and extra in ("passthrough", "typed"):
                omitted = UNKNOWN  # an undeclared key could already carry another type
            supplied = accepts_extra(extra)
            if added:
                self.emit(child, "field_added", None, presence, omitted, supplied)
            else:
                self.emit(child, "field_removed", presence, None, supplied, omitted)
        if old_extra != new_extra:
            receive = OK if old_extra in ("reject", "strip") else accepts_extra(new_extra)
            send = OK if new_extra in ("reject", "strip") else accepts_extra(old_extra)
            self.emit(path + ".*", "catchall", old_extra, new_extra, receive, send)
        elif old_extra == "typed":
            self.walk(path + ".*", a["catchall"], b["catchall"])

    def unions(self, path, a, b):
        tag = a.get("discriminator")
        if tag != b.get("discriminator"):
            self.emit(path, "discriminator", tag, b.get("discriminator"))
            return
        if tag is not None:
            left, right = self.old.tags(a), self.new.tags(b)
            if left is None or right is None:
                self.emit(path, "ambiguous_tags", tag, tag)
                return
            for key in sorted(left.keys() | right.keys()):
                branch = f"{path}[{field_path('', tag)}={key}]"
                if key not in left:
                    self.emit(branch, "variant_added", None, json.loads(key), *WIDEN)
                elif key not in right:
                    self.emit(branch, "variant_removed", json.loads(key), None, *NARROW)
                else:
                    self.walk(branch, left[key], right[key])
            return
        # Unlabelled alternatives can overlap. Match disjoint JSON kinds, or
        # remove exact matches and point at the unmatched part conservatively.
        def groups(graph, union):
            result = {}
            for option in union["options"]:
                result.setdefault(graph.nodes[option]["kind"], []).append(option)
            return result
        left, right = groups(self.old, a), groups(self.new, b)
        disjoint = (left.keys() | right.keys()) <= {"string", "number", "null", "array", "boolean", "object"}
        for kind in sorted(left.keys() | right.keys()):
            old, new = left.get(kind, []), right.get(kind, [])
            branch = f"{path}<{kind}>"
            ca = {self.old.color[i]: i for i in old}
            cb = {self.new.color[j]: j for j in new}
            removed = [ca[c] for c in ca.keys() - cb.keys()]
            added = [cb[c] for c in cb.keys() - ca.keys()]
            if len(removed) == len(added) == 1:
                self.walk(branch, removed[0], added[0], uncertain=not disjoint or len(ca) > 1)
            elif disjoint and not old:
                self.emit(branch, "variant_added", None, kind, *WIDEN)
            elif disjoint and not new:
                self.emit(branch, "variant_removed", kind, None, *NARROW)
            elif removed or added:
                self.emit(branch, "union_options", len(removed), len(added))

    def constraints(self, path, a, b):
        k = a["kind"]
        old, new = a.get("checks", []), b.get("checks", [])
        if old == new and a.get("integer") == b.get("integer") and not (
            k == "string" and self.old.unit != self.new.unit
        ):
            return
        known = LENGTH if k in ("array", "string") else NUMERIC if k == "number" else set()
        if k == "string" and old[:1] == new[:1] == [{"kind": "trim"}]:
            # Both validate the trimmed string; trim moving across a bound is
            # not equivalent and must still go through the unknown case.
            old, new = old[1:], new[1:]
        if any(c["kind"] not in known for c in old + new):
            if old != new:
                self.emit(path, "checks", old, new)
            if k == "string" and self.old.unit != self.new.unit:
                self.emit(path, "length", length_range(self.old, a), length_range(self.new, b))
        elif k in ("string", "array"):
            x, y = length_range(self.old, a), length_range(self.new, b)
            if x != y and (old or new):
                self.emit(path, "length", x, y, length_fits(x, y), length_fits(y, x))
        elif k == "number":
            x, y = number_range(a), number_range(b)
            if x != y:
                self.emit(path, "number", a, b, number_fits(x, y), number_fits(y, x))


def summary(changes, direction):
    counts = Counter(change[direction] for change in changes)
    status = BREAK if counts[BREAK] else UNKNOWN if counts[UNKNOWN] else OK
    return {"status": status, **{k: counts[k] for k in (OK, BREAK, UNKNOWN)}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("old")
    parser.add_argument("new")
    parser.add_argument("--root", action="append", help="restrict to a named root (repeatable)")
    parser.add_argument("--direction", choices=(*DIRECTIONS, "both"), default="both",
                        help="exit status for receive (old -> new), send (new -> old) or both")
    args = parser.parse_args()
    try:
        old, new = Graph(args.old, args.root), Graph(args.new, args.root)
        missing = set(args.root or []) - old.roots.keys() - new.roots.keys()
        if missing:
            raise ValueError(f"unknown roots: {sorted(missing)}")
        changes = Diff(old, new).run()
        totals = {d: summary(changes, d) for d in DIRECTIONS}
        statuses = {s["status"] for d, s in totals.items() if args.direction in ("both", d)}
        status = BREAK if BREAK in statuses else UNKNOWN if UNKNOWN in statuses else OK
        scope = {name: {"roots": len(g.roots), "reachable": len(g.edges)}
                 for name, g in (("old", old), ("new", new))}
        print(canonical(dict(scope=scope, direction=args.direction, status=status,
                             summary=totals, changes=changes)))
        return {OK: 0, BREAK: 1, UNKNOWN: 2}[status]
    except (OSError, ValueError, TypeError, KeyError, RecursionError, OverflowError) as exc:
        print(f"schema diff: {exc}", file=sys.stderr)
        return 3


if __name__ == "__main__":
    sys.exit(main())
