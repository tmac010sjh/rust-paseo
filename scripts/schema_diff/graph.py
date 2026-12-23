"""Read the reachable portion of the paseo-protocol schema table, not JSON Schema."""

import json
from pathlib import Path


def canonical(value):
    # In particular, don't let Python's True == 1 collapse two wire literals.
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


# Only these slots are references. A default/catch value can itself be an integer.
SLOTS = {
    "object": ("catchall",), "array": ("element",), "record": ("key", "value"),
    "intersection": ("left", "right"), "pipe": ("inner", "item", "output"),
    **{kind: ("inner",) for kind in (
        "alias", "optional", "nullable", "default", "prefault", "catch"
    )},
}


def split_node(node, unit):
    """Separate local data from labelled edges, dropping incidental ordering."""
    data = node.copy()
    kind = data["kind"]
    edges = []
    for slot in SLOTS.get(kind, ()):
        if slot in ("catchall", "item", "output") and data.get(slot) is None:
            continue
        label = "side" if kind == "intersection" else slot
        edges.append((label, data.pop(slot)))
    if kind == "object":
        fields = data.pop("fields")
        if not isinstance(fields, list) or len(dict(fields)) != len(fields):
            raise ValueError("expected unique object fields")
        edges.extend(("field:" + name, child) for name, child in fields)
    if kind == "union":
        options = data.pop("options")
        if not isinstance(options, list):
            raise ValueError("expected union options")
        edges.extend(("option", option) for option in options)
    if kind in ("enum", "literal"):
        if not isinstance(data["values"], list):
            raise ValueError("expected literal values")
        data["values"] = sorted(data["values"], key=canonical)
    for flag in ("missing", "integer"):
        if flag in data and not isinstance(data[flag], bool):
            raise ValueError(f"expected a boolean {flag}")
    checks = data.get("checks", [])
    if not isinstance(checks, list):
        raise ValueError("expected a list of checks")
    for check in checks:
        if not isinstance(check, dict) or not isinstance(check.get("kind"), str):
            raise ValueError("invalid check")
        if check["kind"] in ("min_length", "max_length"):
            if type(check["value"]) is not int or check["value"] < 0:
                raise ValueError("expected a nonnegative length")
            if kind == "string":
                data["string_length_unit"] = unit
        if check["kind"] in ("greater_than", "less_than") and type(check["value"]) not in (int, float):
            raise ValueError("expected a number bound")
    return data, edges


class Graph:
    def __init__(self, path, selected):
        table = json.loads(Path(path).read_text(encoding="utf-8"))
        self.nodes = table["nodes"]
        self.unit = table["string_length_unit"]
        if self.unit not in ("utf16", "unicode_code_points"):
            raise ValueError(f"{path}: invalid string_length_unit")
        if not isinstance(self.nodes, list) or not isinstance(table["roots"], dict):
            raise ValueError(f"{path}: expected nodes array and roots object")
        self.roots = {k: v for k, v in table["roots"].items() if not selected or k in selected}
        self.local = {}
        self.edges = {}
        pending = list(self.roots.values())
        while pending:
            index = pending.pop()
            if type(index) is not int or not 0 <= index < len(self.nodes):
                raise ValueError(f"{path}: invalid node reference {index!r}")
            if index in self.edges:
                continue
            node = self.nodes[index]
            try:
                if not isinstance(node, dict) or not isinstance(node.get("kind"), str):
                    raise ValueError("expected a node with a kind")
                self.local[index], self.edges[index] = split_node(node, self.unit)
            except (ValueError, KeyError, TypeError) as exc:
                raise ValueError(f"{path}: node {index}: {exc}") from exc
            pending.extend(child for _, child in self.edges[index])

    def tags(self, union):
        """Mirror schema.rs literal_tag; tags are values, never option positions."""
        name = union["discriminator"]
        tags = {}
        for index in union["options"]:
            obj = self.nodes[index]
            seen = set()
            while obj["kind"] in ("pipe", "alias"):
                if obj["inner"] in seen:
                    raise ValueError("cyclic union tag wrapper")
                seen.add(obj["inner"])
                obj = self.nodes[obj["inner"]]
            field = dict(obj.get("fields", [])).get(name)
            if field is None or not self.nodes[field].get("values"):
                return None
            for value in self.nodes[field]["values"]:
                key = canonical(value)
                if key in tags:
                    return None
                tags[key] = index
        return tags


def match_graphs(old, new):
    """Partition both graphs together by shape, including cyclic components.

    Each round only splits classes: nodes with the same local data must also
    have matching edges to equivalent children. At the fixed point neither
    array indices nor the sharing/duplication of subgraphs affects equality.
    """
    classes = {}
    for graph in (old, new):
        graph.color = {i: classes.setdefault(canonical(data), len(classes))
                       for i, data in graph.local.items()}
    while True:
        refined = {}
        for graph in (old, new):
            colors = {}
            for i, edges in graph.edges.items():
                children = tuple(sorted((label, graph.color[j]) for label, j in edges))
                key = (graph.color[i], children)
                colors[i] = refined.setdefault(key, len(refined))
            graph.color = colors
        if len(refined) == len(classes):
            return
        classes = refined
