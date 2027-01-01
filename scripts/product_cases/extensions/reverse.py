"""Compare independently discovered public surfaces. No approvals or parity verdicts."""

import json
from collections.abc import Iterable
from typing import NamedTuple

# One row per public position. Repeated wire events belong in an ordered value,
# not in duplicate rows. Callers supply the same version and scenario per side.
Inventory = Iterable[tuple[str, str, object]]


class Gap(NamedTuple):
    surface: str
    name: str
    direction: str


def _index(rows: Inventory) -> dict[tuple[str, str], str]:
    index = {}
    for surface, name, value in rows:
        key = surface, name
        if not surface.strip() or not name.strip() or key in index:
            raise ValueError("empty or duplicate public position")
        # Compare decoded JSON by type even inside objects (Python: False == 0).
        # Object member order is irrelevant, but array order and repeats matter.
        index[key] = json.dumps(value, sort_keys=True, allow_nan=False)
    if not index:
        raise ValueError("missing inventory")
    return index


def differences(node: Inventory, rust: Inventory) -> list[Gap]:
    """Keep both directions; never include potentially sensitive values in diagnostics."""
    actual = _index(rust)
    reference = _index(node)
    gaps = []
    for key in sorted(actual.keys() | reference.keys()):
        if key not in reference:
            gaps.append(Gap(*key, "rust_only"))
        elif key not in actual:
            gaps.append(Gap(*key, "node_only"))
        elif actual[key] != reference[key]:
            gaps.append(Gap(*key, "changed"))
    return gaps
