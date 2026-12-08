#!/usr/bin/env python3
"""Compare synthetic storage projection with read-only @getpaseo/server v0.18.2.

This is a Python prototype vs Node oracle, not Rust/client/Relay compatibility proof.
"""
from __future__ import annotations

import copy
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

from cutover_verify import (PENDING_GATES, ROOT, SafeArgumentParser, Sandbox, VerificationError, digest,
                            load_corpus, parse_json, preview_home, require)

DEFAULT_BASELINE = Path("/home/ubuntu/ws/project/.tools/node/lib/node_modules/@getpaseo/cli/node_modules/@getpaseo")


def node_projection(sandbox: Sandbox, home: Path, baseline: Path) -> dict:
    node = shutil.which("node")
    require(node is not None, "node_unavailable")
    process_home = sandbox.root / "process-home"
    process_home.mkdir(mode=0o700, exist_ok=True)
    # Avoid inherited provider credentials, daemon endpoints, NODE_OPTIONS or proxy settings.
    environment = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "HOME": str(process_home),
                   "PASEO_HOME": str(home), "PI_OFFLINE": "1", "LANG": "C.UTF-8",
                   "TMPDIR": tempfile.gettempdir()}
    try:
        result = subprocess.run(
            [node, str(ROOT / "tests/cutover_node_oracle.mjs"), "--home", str(home),
             "--node-baseline", str(baseline)], cwd=sandbox.root,
            env=environment, capture_output=True, timeout=20, check=False)
    except subprocess.TimeoutExpired as exc:
        raise VerificationError("node_oracle_timeout") from exc
    require(result.returncode == 0, "node_oracle_failed")
    report = parse_json(result.stdout)
    require(report.get("schema_version") == 1 and report.get("status") == "passed", "node_oracle_failed")
    return report


def run_oracle(baseline: Path) -> dict:
    corpus = load_corpus()
    cases = []
    for fault in (None, "corrupt_agent", "corrupt_workspace_registry"):
        fixture = copy.deepcopy(corpus)
        if fault:
            path = ("agents/synthetic-project/agent-active.json" if fault == "corrupt_agent"
                    else "projects/workspaces.json")
            fixture["files"][path] = {"encoding": "text", "value": "{invalid-synthetic-json\n"}
        with Sandbox() as sandbox:
            source = sandbox.materialize(fixture)
            sandbox.seal(source)
            source_before = sandbox.inventory(source)
            home = sandbox.root / "load-home"
            sandbox.clone(source, home)
            sandbox.seal(home)
            before = sandbox.inventory(home)
            if fault:
                try:
                    preview_home(sandbox, home)
                except VerificationError:
                    pass
                else:
                    raise VerificationError("python_failed_to_detect_corruption")
            else:
                expected = preview_home(sandbox, home)
            actual = node_projection(sandbox, home, baseline)
            require(before == sandbox.inventory(home) and source_before == sandbox.inventory(source),
                    "oracle_modified_home")
            if fault:
                counts = {"agents": 1 if fault == "corrupt_agent" else 2,
                          "projects": 1, "workspaces": 0 if fault == "corrupt_workspace_registry" else 1}
                require(actual["load_errors"] > 0 and actual["counts"] == counts,
                        "unexpected_node_corruption_behavior")
                cases.append({"case": fault, "python_rejected": True, "node_silent_loss_detected": True,
                              "node_counts": actual["counts"], "source_and_copy_unchanged": True})
            else:
                counts = {kind: len(expected[kind]) for kind in ("agents", "projects", "workspaces")}
                require(actual["load_errors"] == 0 and actual["counts"] == counts,
                        "oracle_record_loss")
                require(actual["projection_sha256"] == digest(expected), "oracle_projection_mismatch")
                cases.append({"case": "synthetic_baseline", "projection_match": True,
                              "projection_sha256": actual["projection_sha256"], "counts": counts,
                              "source_and_copy_unchanged": True})
    return {"schema_version": 1, "status": "passed", "scope": "offline_node_storage_oracle",
            "baseline_version": "0.18.2", "ready_for_production": False,
            "cases": cases, "pending_gates": list(PENDING_GATES)}


def main(argv=None) -> int:
    parser = SafeArgumentParser(description=__doc__)
    parser.add_argument("--node-baseline", type=Path, default=DEFAULT_BASELINE,
                        help="read-only @getpaseo package root containing server/ and relay/")
    try:
        args = parser.parse_args(argv)
        report = run_oracle(args.node_baseline)
    except (VerificationError, OSError, ValueError, KeyError, TypeError, AttributeError, RecursionError) as exc:
        report = {"schema_version": 1, "status": "failed", "scope": "offline_node_storage_oracle",
                  "ready_for_production": False,
                  "error_code": str(exc) if isinstance(exc, VerificationError) else "oracle_io_error",
                  "pending_gates": list(PENDING_GATES)}
    print(json.dumps(report, ensure_ascii=False, sort_keys=True))
    return 0 if report["status"] == "passed" else 2


if __name__ == "__main__":
    raise SystemExit(main())
