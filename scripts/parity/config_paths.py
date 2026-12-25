#!/usr/bin/env python3
"""Inventory fixed persisted-config paths and distinguish them from daemon WS declarations."""
from __future__ import annotations

import argparse
from collections import Counter
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

if __package__:
    from . import matrix as m
else:
    import matrix as m

BASE = Path(__file__).resolve().parent
SOURCE = "server/dist/server/server/persisted-config.js"
REVIEWED = "2f3f8da99db3ef44585f1f48dadcd3706010ace428bac4d8d4717b63ecedf6b6"
WIRE_PREFIXES = {"get_daemon_config_response": "payload.config.",
                 "set_daemon_config_request": "config.",
                 "set_daemon_config_response": "payload.config."}


def source(contracts):
    package = contracts["upstream"]["packages"]["server"]
    return {"version": m.UPSTREAM_VERSION, "module": SOURCE, "server_sha256": package["tree_sha256"]}


def checked_paths(snapshot, contracts):
    if (not isinstance(snapshot, dict) or set(snapshot) != {"source", "paths"}
            or snapshot["source"] != source(contracts)
            or hashlib.sha256(m._json_dump(snapshot["paths"]).encode()).hexdigest() != REVIEWED):
        raise m.MatrixError("unreviewed persisted config inventory or server package")
    return snapshot["paths"]


def capture(upstream, contracts):
    """Inspect Zod on an empty object. No commands, fixture values or daemon required."""
    upstream = upstream.resolve()
    node = shutil.which("node")
    packages = contracts["upstream"]["packages"]
    if not node or m._package_inventory(upstream) != packages:
        raise m.MatrixError("config path oracle unavailable or not pinned")
    with tempfile.TemporaryDirectory(prefix="rp5l-config-paths-") as root:
        env = {"PATH": "/usr/bin:/bin", "HOME": root, "PASEO_HOME": root, "TMPDIR": root}
        try:
            result = subprocess.run([node, BASE / "config_paths.mjs", upstream / SOURCE], cwd=root, env=env,
                                    stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=20, check=True)
            paths = json.loads(result.stdout)
        except (OSError, subprocess.SubprocessError, ValueError):
            raise m.MatrixError("persisted config schema probe failed") from None
        if result.stderr or any(Path(root).iterdir()) or m._package_inventory(upstream) != packages:
            raise m.MatrixError("unexpected config probe output, file or package change")
    snapshot = {"source": source(contracts), "paths": paths}
    checked_paths(snapshot, contracts)
    return snapshot


def flag_witnesses(rpc):
    """Only this boolean is projected by matrix._archive_observation. No whole-response verdicts."""
    key = "autoArchiveAfterMerge"
    links = {"reply": {}, "events_before": {}}
    for item in rpc["items"]:
        if item["suite"] != "config" or item["method"] not in (
                "get_daemon_config_request", "set_daemon_config_request", "daemon.config.reload.request"):
            continue
        for location, groups in links.items():
            if location == "events_before" and item["method"] == "get_daemon_config_request":
                continue  # The get exchange has no event window.
            sequences = []
            for side in ("upstream", "rust"):
                result = item[side]
                observations = [result] if location == "reply" else result["events_before"]
                values = [r["config"][key] for r in observations if key in r.get("config", {})]
                if any(type(v) is not bool for v in values):
                    raise m.MatrixError("non-boolean archive flag cannot establish field parity")
                sequences.append(values)
            node, rust = sequences
            if not node and not rust:
                continue
            if node and rust:
                status = "equal" if node == rust else "different"
            else:
                status = "upstream_only" if node else "rust_only"
            groups.setdefault(status, []).append(item["id"])
    return links


def schema_index(snapshot, contracts, rpc):
    """Full path candidates only; the daemon namespace is outside the WS config object."""
    paths = checked_paths(snapshot, contracts)
    wires = {s["wire"]: {f["path"] for f in s["fields"]} for s in contracts["ws"]["interfaces"]
             if s["wire"] in WIRE_PREFIXES}
    if wires.keys() != WIRE_PREFIXES.keys():
        raise m.MatrixError("missing daemon config WS declarations")
    rows = {}
    for path, kind in paths.items():
        relative = path.removeprefix("daemon.")
        declarations = {wire: prefix + relative for wire, prefix in WIRE_PREFIXES.items()
                        if prefix + relative in wires[wire]}
        rows[path] = {"schema_node": kind, "wire_candidates": declarations}
    rows["daemon.autoArchiveAfterMerge"]["ws_boolean_sample_ids"] = flag_witnesses(rpc)
    return rows


def index(snapshot, contracts, report, rpc):
    """Join reviewed *direct* CLI samples. Do not expand root reads, objects, fixtures or readbacks."""
    rows = schema_index(snapshot, contracts, rpc)
    excluded, outcomes, results = {}, Counter(), Counter()
    for item in report["items"]:
        outcome = item["upstream"]["outcome"]
        args = item["args"]
        if outcome.startswith("missing-"):
            reason = "argument_rejected"
        elif not args and outcome == "read":
            reason = "root_read"
        elif item["variant"] in ("invalid", "unknown") and outcome == "rejected" and args and args[0] not in rows:
            reason = "path_rejected"
        else:
            if not args or args[0] not in rows or outcome not in ("read", "saved", "rejected"):
                raise m.MatrixError("unrecognized direct CLI config path or outcome")
            row = rows[args[0]]
            row.setdefault("sample_ids_by_node_outcome", {}).setdefault(outcome, []).append(item["id"])
            outcomes[outcome] += 1
            results[item["category"]] += 1
            continue
        excluded.setdefault(reason, []).append(item["id"])
    return {"summary": {"fixed_paths": len(rows),
                        "direct_cli_paths": sum("sample_ids_by_node_outcome" in r for r in rows.values()),
                        "direct_cli_results": results, "direct_node_outcomes": outcomes,
                        "wire_candidates": Counter(k for r in rows.values() for k in r["wire_candidates"])},
            "paths": rows, "other_cli_sample_ids": excluded}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--upstream", type=Path, default=m.DEFAULT_UPSTREAM)
    parser.add_argument("--output", type=Path, default=BASE / "config-paths.json")
    args = parser.parse_args()
    try:
        snapshot = capture(args.upstream, m._load_json(BASE / "contracts.json"))
        m._write_json(args.output, snapshot)
        print(f"{len(snapshot['paths'])} fixed persisted config paths")
        return 0
    except (m.MatrixError, OSError, KeyError, TypeError, ValueError) as exc:
        print(f"config paths: {exc if isinstance(exc, m.MatrixError) else type(exc).__name__}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
