#!/usr/bin/env python3
"""W4.3 real Rust storage rehearsal on the fixed synthetic corpus, never a daemon.

Build the cutover_probe example first. Contract: docs/prd/rp-4c-cutover-readiness-pack.md.
The pure-Python cutover_verify.py --dry-run remains independently runnable.
"""
from __future__ import annotations

import copy
import json
import os
from pathlib import Path, PurePosixPath
import subprocess
import tempfile

from cutover_oracle import DEFAULT_BASELINE, node_projection
from cutover_verify import (PENDING_GATES, SafeArgumentParser, Sandbox, VerificationError, canonical, digest,
                            load_corpus, no_link_path, parse_json, preview_home, read_regular,
                            relative_path, require)

PROBE_TARGETS = (
    Path("/home/ubuntu/ws/project/rust-paseo/target/wt-rp-4c-cutover-readiness-pack"),
    Path("/dev/shm/rust-paseo-wt-rp-4c-cutover-readiness-pack"),
)
PENDING = ["rust_daemon_load_and_writeback", *PENDING_GATES[1:]]
MARKER = b"synthetic-cutover-storage-v1\n"


def checked_probe(probe: Path) -> Path:
    probe = no_link_path(probe)
    allowed = {root / profile / "examples/cutover_probe"
               for root in PROBE_TARGETS for profile in ("debug", "release")}
    require(probe in allowed, "rust_probe_path_forbidden")
    require(probe.is_file() and os.access(probe, os.X_OK), "rust_probe_unavailable")
    return probe


def invoke_probe(sandbox: Sandbox, home: Path, probe: Path, mode: str) -> dict:
    home = sandbox.path(home)
    require(mode in {"read-only", "writeback"}, "invalid_probe_mode")
    # No provider credentials, production daemon endpoint, LD_PRELOAD, etc.
    environment = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "HOME": str(sandbox.root),
                   "PASEO_HOME": str(home), "LANG": "C.UTF-8", "TMPDIR": tempfile.gettempdir()}
    try:
        result = subprocess.run([str(probe), "--home", str(home), "--mode", mode],
                                env=environment, cwd=sandbox.root, capture_output=True,
                                timeout=20, check=False)
    except subprocess.TimeoutExpired as exc:
        raise VerificationError("rust_probe_timeout") from exc
    report = parse_json(result.stdout)
    require(isinstance(report, dict) and report.get("schema_version") == 1, "rust_probe_invalid_report")
    if report.get("status") == "failed":
        require(result.returncode == 2 and report.get("error_code") == "rust_storage_probe_failed",
                "rust_probe_invalid_report")
        return {"status": "failed"}
    require(result.returncode == 0 and report.get("status") == "passed"
            and report.get("scope") == "isolated_rust_storage_probe" and report.get("mode") == mode,
            "rust_probe_invalid_report")
    return report


def normalized_agent(row: dict) -> dict:
    """Only documented Rust serde defaults/nullable omissions; keep every other field."""
    row = copy.deepcopy(row)
    for key in ("workspaceId", "archivedAt"):
        if row.get(key) is None:
            row.pop(key, None)
    for key, value in (("lastStatus", "closed"), ("labels", {}), ("metadata", {})):
        row.setdefault(key, value)
    return row


def raw_state(sandbox: Sandbox, home: Path) -> dict:
    # This digest includes fields that Node's schemas intentionally strip.
    agents = []
    for relative, entry in sandbox.inventory(home).entries.items():
        path = PurePosixPath(relative)
        if entry["kind"] == "file" and path.parts[0] == "agents" and path.suffix == ".json":
            agents.append(normalized_agent(sandbox.read_json(home / relative)))
    return {"config": sandbox.read_json(home / "config.json"),
            "agents": sorted(agents, key=lambda row: row["id"]),
            "projects": sorted(sandbox.read_json(home / "projects/projects.json"), key=lambda row: row["projectId"]),
            "workspaces": sorted(sandbox.read_json(home / "projects/workspaces.json"), key=lambda row: row["workspaceId"])}


def verify_probe_state(report: dict, expected: dict) -> None:
    expected_counts = {kind: len(expected[kind]) for kind in ("agents", "projects", "workspaces")}
    require(report.get("status") == "passed" and report.get("counts") == expected_counts
            and report.get("load_issues") == 0 and report.get("identity_roundtrip_unchanged") is True,
            "rust_storage_record_loss")
    require(report.get("before_sha256") == digest(expected)
            and report.get("reopened_sha256") == digest(expected), "rust_storage_full_record_mismatch")


def verify_writeback(sandbox: Sandbox, source: Path, home: Path, mapping: dict) -> dict:
    before, after = sandbox.inventory(source), sandbox.inventory(home)
    agent_files = {name for name, entry in before.entries.items()
                   if entry["kind"] == "file" and name.startswith("agents/") and name.endswith(".json")}
    require(set(mapping) == agent_files and len(set(mapping.values())) == len(mapping), "invalid_writeback_mapping")
    for name in (*mapping, *mapping.values()):
        relative_path(name)
        require(name.startswith("agents/") and name.endswith(".json"), "invalid_writeback_mapping")
    expected_entries = set(before.entries) - set(mapping)
    expected_entries.update(mapping.values())
    for target in mapping.values():
        expected_entries.update(parent.as_posix() for parent in PurePosixPath(target).parents
                                if parent != PurePosixPath("."))
    require(set(after.entries) == expected_entries, "unexpected_writeback_paths")
    transformed = {"config.json", "daemon-keypair.json", "projects/projects.json", "projects/workspaces.json"}
    for name, entry in before.entries.items():
        if name in mapping:
            require(after.entries[mapping[name]]["kind"] == "file", "unexpected_writeback_paths")
            require(canonical(sandbox.read_json(home / mapping[name]))
                    == canonical(normalized_agent(sandbox.read_json(source / name))),
                    "agent_writeback_field_loss")
        elif name in transformed:
            require(after.entries[name]["kind"] == "file", "unexpected_writeback_paths")
            original, actual = sandbox.read_json(source / name), sandbox.read_json(home / name)
            if name.startswith("projects/"):
                identity = "projectId" if name == "projects/projects.json" else "workspaceId"
                original = sorted(original, key=lambda row: row[identity])
                actual = sorted(actual, key=lambda row: row[identity])
            require(canonical(original) == canonical(actual), "json_writeback_field_loss")
        else:
            require(after.entries[name] == entry, "unapproved_writeback_change")
    for name in expected_entries - set(before.entries) - set(mapping.values()):
        require(after.entries[name]["kind"] == "dir", "unexpected_writeback_paths")
    return {"exact_allowlist_matched": True, "agent_relocations": len(mapping),
            "full_record_and_unknown_fields_preserved": True, "identity_and_opaque_bytes_preserved": True,
            "manifest_sha256": after.sha256}


def run_storage_rehearsal(probe: Path, baseline: Path) -> dict:
    probe = checked_probe(probe)
    corpus = load_corpus()
    cases = []
    for mode in ("read-only", "writeback"):
        with Sandbox() as sandbox:
            sandbox.new_file(sandbox.root / ".cutover-storage-probe", MARKER)
            source = sandbox.materialize(corpus)
            sandbox.seal(source)
            source_before = sandbox.inventory(source)
            snapshot, home = sandbox.root / "snapshot-home", sandbox.root / "load-home"
            sandbox.clone(source, snapshot)
            sandbox.seal(snapshot)
            snapshot_before = sandbox.inventory(snapshot)
            sandbox.clone(snapshot, home)
            expected = raw_state(sandbox, home)
            expected_projection = digest(preview_home(sandbox, home))
            if mode == "read-only":
                sandbox.seal(home)
            before = sandbox.inventory(home)
            actual = invoke_probe(sandbox, home, probe, mode)
            verify_probe_state(actual, expected)
            if mode == "read-only":
                require(before == sandbox.inventory(home), "rust_read_modified_home")
                writeback = None
            else:
                writeback = verify_writeback(sandbox, source, home, corpus["rust_writeback_paths"])
                sandbox.seal(home)
            node_before = sandbox.inventory(home)
            node = node_projection(sandbox, home, baseline)
            require(node.get("load_errors") == 0 and node.get("counts") == actual["counts"]
                    and node.get("projection_sha256") == expected_projection, "rust_to_node_projection_mismatch")
            require(node_before == sandbox.inventory(home), "node_reopen_modified_home")
            require(source_before == sandbox.inventory(source) and snapshot_before == sandbox.inventory(snapshot),
                    "source_or_snapshot_changed")
            case = {"case": mode, "status": "passed", "counts": actual["counts"],
                    "full_record_sha256": digest(expected), "identity_read_and_reopen": True,
                    "node_projection_match": True, "source_and_snapshot_unchanged": True}
            if writeback is not None:
                case["writeback"] = writeback
            else:
                case["loaded_copy_unchanged"] = True
            cases.append(case)
    for name in ("corrupt_agent", "corrupt_workspace_registry", "duplicate_agent_id", "invalid_credential"):
        with Sandbox() as sandbox:
            sandbox.new_file(sandbox.root / ".cutover-storage-probe", MARKER)
            fixture = copy.deepcopy(corpus)
            if name == "duplicate_agent_id":
                fixture["files"]["agents/duplicate.json"] = copy.deepcopy(fixture["files"]["agents/agent-archived.json"])
            else:
                relative = {"corrupt_agent": "agents/synthetic-project/agent-active.json",
                            "corrupt_workspace_registry": "projects/workspaces.json",
                            "invalid_credential": "local-credential"}[name]
                fixture["files"][relative] = {"encoding": "text", "value": "{invalid-synthetic-json\n"}
            home = sandbox.materialize(fixture, "load-home")
            before = sandbox.inventory(home)
            actual = invoke_probe(sandbox, home, probe, "writeback")
            require(actual["status"] == "failed", "rust_probe_did_not_reject_invalid_input")
            require(before == sandbox.inventory(home), "rust_probe_wrote_after_invalid_load")
            require(before == sandbox.inventory(home), "rust_probe_wrote_after_corrupt_load")
            cases.append({"case": name, "status": "passed", "probe_rejected_before_write": True,
                          "loaded_copy_unchanged": True})
    return {"schema_version": 1, "status": "passed", "scope": "isolated_rust_storage_rehearsal",
            "ready_for_production": False, "cases": cases, "pending_gates": list(PENDING)}


def main(argv=None) -> int:
    parser = SafeArgumentParser(description=__doc__)
    parser.add_argument("--probe", type=Path, required=True, help="prebuilt isolated cutover_probe example")
    parser.add_argument("--node-baseline", type=Path, default=DEFAULT_BASELINE)
    try:
        args = parser.parse_args(argv)
        report = run_storage_rehearsal(args.probe, args.node_baseline)
    except (VerificationError, OSError, ValueError, KeyError, TypeError, AttributeError, RecursionError) as exc:
        report = {"schema_version": 1, "status": "failed", "scope": "isolated_rust_storage_rehearsal",
                  "ready_for_production": False,
                  "error_code": str(exc) if isinstance(exc, VerificationError) else "storage_rehearsal_io_error",
                  "pending_gates": list(PENDING)}
    print(json.dumps(report, ensure_ascii=False, sort_keys=True))
    return 0 if report["status"] == "passed" else 2


if __name__ == "__main__":
    raise SystemExit(main())
