#!/usr/bin/env python3
"""Offline reproduction of the tracked-primary error/GC race (bug-808732).

Requires an explicit path to agent-swarm's paseo_parallel_gc.py. All CLI calls,
local metadata and rollover discovery are mocked. No daemon or model is used.
The default mode verifies the observed failure. --expect-protected is the
regression gate for the external GC owner. Both modes check that expired,
untracked and completed sessions remain eligible for cleanup.
"""

from __future__ import annotations

import argparse
import datetime as dt
import hashlib
import importlib.util
import json
from pathlib import Path
import sys
import tempfile
from unittest.mock import patch


def load_gc(path: Path):
    # Importing the external module must not create __pycache__ in its project.
    sys.dont_write_bytecode = True
    spec = importlib.util.spec_from_file_location("closed_session_gc_repro", path)
    if spec is None or spec.loader is None:
        raise ValueError("Cannot load the specified GC module")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def scenario(
    gc,
    *,
    status: str,
    successor: bool = False,
    protected: bool = False,
    age_sec: float = 0.1,
    worker_status: str = "running",
    tracked_agent_id: str = "primary",
    error_grace_sec: float | None = None,
):
    with tempfile.TemporaryDirectory(prefix="closed-gc-repro-") as root:
        base = Path(root)
        workdir = str(base / "worktrees" / "worker")
        agent_id = "successor" if successor else "primary"
        now = 1_700_000_000.0
        updated_at = dt.datetime.fromtimestamp(now - age_sec, dt.timezone.utc).isoformat()
        archives = []

        class FakeCli:
            def __init__(self, **_kwargs):
                pass

            def list_agents(self):
                if archives:
                    return []
                return [{"id": agent_id, "name": "[并行开发] worker", "status": status, "cwd": workdir}]

            def inspect_agent(self, requested_id):
                assert requested_id == agent_id
                return {
                    "Status": "closed" if archives else status,
                    "Archived": bool(archives),
                    "ArchivedAt": updated_at if archives else None,
                    "UpdatedAt": updated_at,
                    "PendingPermissions": [],
                }

            def archive_agent(self, requested_id):
                assert requested_id == agent_id
                archives.append(requested_id)
                return True, ""

            def list_projects(self):
                return []

            def list_workspaces(self):
                return []

        snapshot = gc.SubprojectSnapshot(
            sub_id="worker", status=worker_status, work_dir=workdir, tracked_agent_id=tracked_agent_id
        )
        grace_override = {} if error_grace_sec is None else {"error_grace_sec": error_grace_sec}
        with (
            patch.object(gc, "PaseoCli", FakeCli),
            patch.object(gc, "_load_local_paseo_metadata", return_value=({}, {})),
            patch.object(gc, "_load_rollover_successors", return_value={"primary": "successor"} if successor else {}),
            patch.object(gc.subprocess, "run", side_effect=AssertionError("Real processes are forbidden")),
        ):
            result = gc.cleanup_parallel_paseo(
                paseo_bin="offline-fake-cli",
                paseo_home=base / "home",
                pi_agent_dir=base / "pi-agent",
                worktrees_root=base / "worktrees",
                status_by_workdir={workdir: snapshot},
                protected_agent_ids=[agent_id] if protected else [],
                now_ts=now,
                **grace_override,
            )
        assert not result.errors, result.errors
        assert len(result.archived_agents) == len(archives)
        assert not result.archived_workspaces
        assert not result.removed_projects
        return {
            "initial_status": status,
            "age_sec": age_sec,
            "archived": bool(archives),
            "worker_observes": FakeCli().inspect_agent(agent_id)["Status"],
            "archive_reason": result.archived_agents[0].reason if archives else None,
        }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--gc-module", required=True, type=Path)
    parser.add_argument("--expect-protected", action="store_true")
    args = parser.parse_args()
    gc = load_gc(args.gc_module.resolve(strict=True))
    cases = {
        "tracked_primary_error": scenario(gc, status="error"),
        "tracked_primary_idle": scenario(gc, status="idle"),
        "tracked_primary_running": scenario(gc, status="running"),
        "rollover_successor_error": scenario(gc, status="error", successor=True),
        "explicitly_protected_error": scenario(gc, status="error", protected=True),
        "tracked_primary_before_grace": scenario(gc, status="error", age_sec=29.9),
        "tracked_primary_at_grace": scenario(gc, status="error", age_sec=30.0),
        "tracked_primary_after_grace": scenario(gc, status="error", age_sec=45.0),
        "rollover_successor_after_grace": scenario(gc, status="error", successor=True, age_sec=45.0),
        "explicitly_protected_after_grace": scenario(gc, status="error", protected=True, age_sec=45.0),
        "paused_worker_error": scenario(gc, status="error", worker_status="paused"),
        "done_worker_error": scenario(gc, status="error", worker_status="done"),
        "untracked_error": scenario(gc, status="error", tracked_agent_id="replacement"),
        "error_grace_disabled": scenario(gc, status="error", error_grace_sec=0.0),
    }
    regression_cases = {"tracked_primary_error", "tracked_primary_before_grace"}
    archive_controls = {
        "tracked_primary_at_grace",
        "tracked_primary_after_grace",
        "rollover_successor_after_grace",
        "paused_worker_error",
        "done_worker_error",
        "untracked_error",
        "error_grace_disabled",
    }
    # These are observable cleanup outcomes, independent of GC's classification
    # internals. Expect both affected primary cases to reproduce on the old GC.
    expected_archived = {
        name: name in archive_controls or (name in regression_cases and not args.expect_protected)
        for name in cases
    }
    checks = {
        name: (
            value["archived"] == expected_archived[name]
            and value["worker_observes"] == ("closed" if expected_archived[name] else value["initial_status"])
            and value["archive_reason"] == ("session_error" if expected_archived[name] else None)
        )
        for name, value in cases.items()
    }
    controls_pass = all(passed for name, passed in checks.items() if name not in regression_cases)
    primary = cases["tracked_primary_error"]
    reproduced = primary["archived"] and primary["worker_observes"] == "closed"
    passed = all(checks.values())
    print(json.dumps({
        "gc_source_sha256": hashlib.sha256(args.gc_module.read_bytes()).hexdigest(),
        "mode": "expect-protected" if args.expect_protected else "reproduce-observed-failure",
        "scenarios": cases,
        "expected_archived": expected_archived,
        "scenario_checks": checks,
        "controls_pass": controls_pass,
        "failure_reproduced": reproduced,
        "passed": passed,
    }, ensure_ascii=False, indent=2))
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
