#!/usr/bin/env python3
"""Run the pinned v0.21 Web UI label replica over the existing paired RPC evidence."""
from __future__ import annotations

import argparse
from collections import Counter
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

if __package__:
    from . import label_behavior as labels, matrix as m
else:
    import label_behavior as labels
    import matrix as m

BASE = Path(__file__).resolve().parent
BUNDLE = 'server/dist/server/web-ui/_expo/static/js/web/index-e354a72cf7a9dd3dac163c7ea59b4b32.js'
PUSH_TARGETS = {"create": "after-conflict", "recolor": "colored", "rename": "after-rename", "delete": "after-delete"}
# Observed order first. The other schedules are deliberate offline perturbations,
# not additional RPCs or evidence that a client actually lost a frame.
SCHEDULES = {
    "continuous": ("seed", "subscribe", "create", "recolor", "rename", "delete"),
    "duplicate": ("after-conflict", "recolor", "recolor", "rename"),
    "gap_delta": ("after-conflict", "rename", "renamed", "delete", "after-delete"),
    "gap_snapshot": ("after-conflict", "rename", "after-rename", "delete"),
}


def run_worker(upstream, server, experiment):
    files = [f for f in server["files"] if f["path"] == BUNDLE]
    if server["version"] != m.UPSTREAM_VERSION or len(files) != 1:
        raise m.MatrixError("missing or ambiguous Web UI contract")
    node = shutil.which("node")
    if not node:
        raise m.MatrixError("Node required for label replica replay")
    with tempfile.TemporaryDirectory(prefix="rp5l-replica-") as root:
        try:
            result = subprocess.run([node, str(BASE / "label_replica_worker.mjs"), str(upstream.resolve() / BUNDLE)],
                input=m._json_dump(experiment), capture_output=True, text=True, cwd=root, timeout=15,
                env={"HOME": root, "PASEO_HOME": str(Path(root) / ".paseo"), "TMPDIR": root})
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise m.MatrixError("label replica worker unavailable") from exc
    if result.returncode or result.stderr:
        raise m.MatrixError("label replica source or replay rejected")
    data = json.loads(result.stdout)
    if data["sha256"] != files[0]["sha256"]:
        raise m.MatrixError("Web UI bundle differs from pinned contract")
    return {**files[0], "modules": data["modules"]}, data["results"]


def inputs(trace, side, vector):
    if not labels.reviewed(vector):
        raise m.MatrixError("unreviewed label requests")
    m._check_rpc_capture(trace, vector, side)
    summary = labels.summary(trace)
    pages, events = {}, {}
    for request, record in labels._pairs(trace):
        key = request["requestId"]
        if request["type"] == labels.LIST:
            page = labels.observation(record).get("label_result")
            if page:
                pages[key] = page
        for frame in record["events_before"]:
            if key in events or key not in PUSH_TARGETS:
                raise m.MatrixError("unreviewed push boundary")
            events[key] = frame["message"]
    if side == "node":
        if not all(summary["snapshot_matches_disk"].values()) or list(events) != list(PUSH_TARGETS):
            raise m.MatrixError("missing Node snapshot or push witness")
        for head, name in enumerate(labels.SNAPSHOTS):
            sync = pages[name]["sync"]
            if sync["generation"] != labels.GENERATION or sync["headSeq"] != head or sync["removals"]:
                raise m.MatrixError("unexpected Node reference snapshot")
        for seq, (key, target) in enumerate(PUSH_TARGETS.items(), 1):
            payload = events[key]["payload"]
            if payload["seq"] != seq or payload["generation"] != pages[target]["sync"]["generation"]:
                raise m.MatrixError("push outside the witnessed generation or sequence")
    windows = summary["catch_up"]
    runs = {key: (row["base"], key) for key, row in windows.items() if row["status"] != "blocked"}
    if side == "node":
        if set(runs) != set(labels.RECONSTRUCT):
            raise m.MatrixError("missing Node label window")
        runs.update(SCHEDULES)
    elif events:
        raise m.MatrixError("review new Rust push evidence before using the Node schedules")
    return pages, events, windows, runs


def contrast(snapshot, page):
    """A catalog comparison is independent of Map insertion order and cursor alignment."""
    sync = page["sync"]
    if sync["mode"] != "snapshot":
        raise m.MatrixError("comparison requires an independent full read")
    expected = {labels._key(v["name"]): v for v in page["labels"]}
    actual = {labels._key(v["name"]): v for v in snapshot["labels"]}
    if len(actual) != len(snapshot["labels"]) or len(expected) != len(page["labels"]):
        raise m.MatrixError("ambiguous catalog")
    return {"catalog_equal": expected == actual,
            "order_equal": list(expected) == list(actual) if expected.keys() == actual.keys() else None,
            "cursor_equal": snapshot.get("cursor") == {"generation": sync["generation"], "afterSeq": sync["headSeq"]},
            "extra": [v for k, v in actual.items() if k not in expected],
            "missing": [v for k, v in expected.items() if k not in actual],
            "changed": [v for k, v in actual.items() if k in expected and v != expected[k]]}


def replay(trace, side, vector, upstream, server):
    pages, events, windows, runs = inputs(trace, side, vector)
    results = {key: {"sample_id": "rpc:labels:" + key, "base": w["base"], "target": w["target"], "blocked": w["reason"]}
               for key, w in windows.items() if w["status"] == "blocked"}
    schedules = {}
    source = None
    if runs:
        source, actual = run_worker(upstream, server, {"pages": pages, "events": events, "runs": list(runs.values())})
        for (name, keys), rows in zip(runs.items(), actual, strict=True):
            previous = None
            steps = []
            for key, row in zip(keys, rows, strict=True):
                state = row["snapshot"]
                step = {"sample_id": "rpc:labels:" + key, "after_seq": state["cursor"]["afterSeq"]}
                if key in events:
                    if type(row.get("accepted")) is not bool:
                        raise m.MatrixError("missing replica update verdict")
                    step.update(accepted=row["accepted"], unchanged=previous == state)
                    target = PUSH_TARGETS[key] if row["accepted"] else None
                elif key in windows:
                    # Never apply a delta to a cursor the replica did not actually hold.
                    base = pages[windows[key]["base"]]["sync"]
                    if previous["cursor"] != {"generation": base["generation"], "afterSeq": base["headSeq"]}:
                        raise m.MatrixError("replica cursor does not match request")
                    target = windows[key]["target"]
                else:
                    target = key
                if target:
                    step.update(target=target, **contrast(state, pages[target]))
                steps.append(step)
                previous = state
            if name in windows:
                results[name] = {"base": keys[0], **steps[-1]}
            else:
                schedules[name] = steps
    counts = Counter("blocked" if "blocked" in row else "equal" if row["catalog_equal"] and row["cursor_equal"]
                     else "different" for row in results.values())
    return source, {"windows": results, "counts": counts, "push_schedules": schedules}


def build(upstream=m.DEFAULT_UPSTREAM, traces_dir=BASE / "traces"):
    server = m._load_json(BASE / "contracts.json")["upstream"]["packages"]["server"]
    vector = m._load_json(BASE / "requests/labels.json")
    report = {"schema_version": 1, "vector_sha256": labels.VECTOR, "inputs_sha256": {}}
    for side in ("node", "rust"):
        path = traces_dir / f"{side}-labels.json"
        report["inputs_sha256"][path.name] = m._sha256(path)
        source, report[side] = replay(m._load_json(path), side, vector, upstream, server)
        if source:
            report["web_ui"] = source
    report["review_ids"] = [row["sample_id"] for row in report["node"]["windows"].values()
                            if not row["catalog_equal"] or not row["cursor_equal"]]
    report["review_action"] = ("Compare removals for renamed vs rename-only in workspace-labels/internal/sequence.js. "
                               "Check same-generation snapshots after catch-up before adopting compaction in Rust; "
                               "a matching cursor does not establish matching labels.")
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--upstream", type=Path, default=m.DEFAULT_UPSTREAM)
    parser.add_argument("--traces-dir", type=Path, default=BASE / "traces")
    parser.add_argument("--output", type=Path, default=BASE / "label-replica-report.json")
    args = parser.parse_args()
    try:
        report = build(args.upstream, args.traces_dir)
        m._write_json(args.output, report)
        print(m._json_dump({s: report[s]["counts"] for s in ("node", "rust")}), end="")
        return 0  # Replay completed; not a compatibility verdict.
    except (m.MatrixError, ValueError, TypeError, KeyError, OSError) as exc:
        print(f"replica replay: {exc if isinstance(exc, m.MatrixError) else type(exc).__name__}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
