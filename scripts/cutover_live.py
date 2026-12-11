#!/usr/bin/env python3
"""Explicit opt-in real Daemon rehearsal on generated data; no production mode."""
from __future__ import annotations
import copy
import os
from pathlib import Path
import signal
import subprocess
import time

from cutover_oracle import DEFAULT_BASELINE, node_projection
from cutover_route import MARKER
from cutover_storage import PROBE_TARGET, normalized_agent
from cutover_verify import (ROOT, SafeArgumentParser, Sandbox, VerificationError, canonical,
                            load_corpus, no_link_path, parse_json, require, write_report, digest, preview_home)

TITLE = "isolated grey write retained after rollback"
LABELS = {"purpose": "offline-rehearsal", "cutover": "retained-on-rust"}
LIFECYCLE_FILES = {"daemon-execution.json", "paseo.pid.lock", "daemon.log", "daemon.log.lock", "cli-client-id"}
LIFECYCLE_DIRS = {"daemon-processes"}


def checked_daemon(binary: Path) -> Path:
    binary = no_link_path(binary)
    require(binary == PROBE_TARGET / "release/paseo-daemon", "live_daemon_path_forbidden")
    require(binary.is_file() and os.access(binary, os.X_OK), "live_daemon_unavailable")
    return binary


def verify_daemon_writeback(sandbox: Sandbox, source: Path, home: Path, corpus: dict) -> dict:
    """Exact expected semantic metadata; all other original bytes remain immutable."""
    before, after = sandbox.inventory(source), sandbox.inventory(home)
    mapping = {"agents/synthetic-project/agent-active.json": corpus["rust_writeback_paths"]["agents/synthetic-project/agent-active.json"]}
    expected = set(before.entries) - set(mapping)
    expected.update(mapping.values())
    for target in mapping.values():
        expected.update(p.as_posix() for p in Path(target).parents if p != Path("."))
    expected.update(LIFECYCLE_FILES)
    # A supervisor directory is opened for recovery, never a provider launched.
    require(set(after.entries) - expected <= LIFECYCLE_DIRS, "unexpected_daemon_writeback_paths")
    require(expected <= set(after.entries), "missing_daemon_writeback_paths")
    require(all(after.entries[p]["kind"] == "file" for p in LIFECYCLE_FILES), "invalid_lifecycle_file")
    for name in set(after.entries) & LIFECYCLE_DIRS:
        require(after.entries[name]["kind"] == "dir", "invalid_lifecycle_directory")
    for name, entry in before.entries.items():
        if name in mapping:
            expected_agent = normalized_agent(sandbox.read_json(source / name))
            actual = sandbox.read_json(home / mapping[name])
            changed_at = actual.get("updatedAt")
            require(isinstance(changed_at, str) and changed_at != expected_agent["updatedAt"], "missing_api_timestamp")
            # Exact set of API-permitted field changes, including type checks.
            from datetime import datetime
            datetime.fromisoformat(changed_at.replace("Z", "+00:00"))
            expected_agent.update(title=TITLE, labels=LABELS, updatedAt=changed_at)
            require(canonical(actual) == canonical(expected_agent), "daemon_agent_field_loss")
        else:
            require(after.entries[name] == entry, "unapproved_daemon_writeback_change")
    return {"exact_allowlist_matched": True, "api_modified_agents": 1,
            "unchanged_agents": 1, "all_ids_and_unknown_fields_preserved": True,
            "original_identity_timeline_and_opaque_bytes_preserved": True,
            "lifecycle_file_count": len(LIFECYCLE_FILES), "manifest_sha256": after.sha256}


def worker_output(command: list[str], environment: dict) -> tuple[int, bytes]:
    """Own and reap only this invocation's process tree, including detached daemons."""
    process = subprocess.Popen(command, env=environment, cwd=ROOT, stdout=subprocess.PIPE,
                               stderr=subprocess.PIPE, start_new_session=True)
    try:
        stdout, _stderr = process.communicate(timeout=120)
        return process.returncode, stdout
    except (subprocess.TimeoutExpired, KeyboardInterrupt):
        # Capture pidfds before terminating the worker: adapters start new process
        # groups, so killing only the worker's group would leak its Daemons.
        handles = []
        def own_tree(pid):
            try:
                tasks = Path(f"/proc/{pid}/task")
                children = set()
                for task in tasks.iterdir():
                    try:
                        children.update(map(int, (task / "children").read_text().split()))
                    except FileNotFoundError:
                        continue
                for child in children:
                    own_tree(child)
                handles.append(os.pidfd_open(pid))
            except ProcessLookupError:
                pass
        own_tree(process.pid)
        try:
            for handle in handles:
                try:
                    signal.pidfd_send_signal(handle, signal.SIGTERM)
                except ProcessLookupError:
                    pass
            try:
                process.communicate(timeout=3)
            except subprocess.TimeoutExpired:
                pass
            for handle in handles:
                try:
                    signal.pidfd_send_signal(handle, signal.SIGKILL)
                except ProcessLookupError:
                    pass
            process.communicate(timeout=3)
        finally:
            for handle in handles:
                os.close(handle)
        raise VerificationError("live_worker_timeout") from None


def run_live(binary: Path) -> dict:
    binary = checked_daemon(binary)
    corpus = load_corpus()
    with Sandbox() as sandbox:
        sandbox.new_file(sandbox.root / ".cutover-live", MARKER)
        for name in ["home", "config", "cache", "data", "state", "tmp", "project"]:
            (sandbox.root / name).mkdir(mode=0o700)
        source = sandbox.materialize(corpus)
        sandbox.seal(source)
        original = sandbox.inventory(source)
        snapshot, home = sandbox.root / "snapshot-home", sandbox.root / "load-home"
        sandbox.clone(source, snapshot)
        sandbox.seal(snapshot)
        frozen = sandbox.inventory(snapshot)
        sandbox.clone(snapshot, home)
        # Same credential/identity are used only on loopback, never on any relay.
        environment = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "LANG": "C.UTF-8",
                       "HOME": str(sandbox.root / "home"), "TMPDIR": str(sandbox.root / "tmp"),
                       "PASEO_HOME": str(home)}
        returncode, stdout = worker_output(["node", str(ROOT / "tests/cutover_live.mjs"),
                                            str(sandbox.root), str(binary)], environment)
        report = parse_json(stdout)
        require(isinstance(report, dict), "invalid_live_report")
        if report.get("status") != "passed":
            # Only fixed worker codes and source locations may leave this process.
            code = report.get("error_code", "live_worker_failed")
            require(isinstance(code, str) and code.replace("_", "").isalnum(), "invalid_live_report")
            raise VerificationError(code + "_lines_" + "_".join(str(n) for n in report.get("source_lines", []) if type(n) is int))
        require(returncode == 0, "live_worker_failed")
        require(original == sandbox.inventory(source) and frozen == sandbox.inventory(snapshot), "source_or_snapshot_changed")
        report["writeback"] = verify_daemon_writeback(sandbox, source, home, corpus)
        expected_projection = digest(preview_home(sandbox, home))
        sandbox.seal(home)
        before_node = sandbox.inventory(home)
        node = node_projection(sandbox, home, DEFAULT_BASELINE)
        require(node.get("load_errors") == 0 and node.get("counts") == {"agents": 2, "projects": 1, "workspaces": 1}
                and node.get("projection_sha256") == expected_projection, "daemon_writeback_node_oracle_mismatch")
        require(before_node == sandbox.inventory(home), "node_reopen_modified_home")
        report["node_oracle_reopened_daemon_writeback"] = True
        report["snapshot"] = original.summary()
        report["source_and_snapshot_unchanged"] = True
        report["pending_gates"] = ["official_app_page", "protected_relay_lifecycle", "release_comparison_and_load_evidence"]
        return report


def main(argv=None):
    parser = SafeArgumentParser(description=__doc__)
    parser.add_argument("--daemon", type=Path, required=True)
    parser.add_argument("--report", type=Path)
    try:
        args = parser.parse_args(argv)
        report = run_live(args.daemon)
        if args.report:
            write_report(args.report, report)
    except (VerificationError, OSError, ValueError, KeyError, TypeError, AttributeError) as exc:
        report = {"schema_version": 1, "status": "failed", "scope": "isolated_real_daemon_cutover",
                  "ready_for_production": False,
                  "error_code": str(exc) if isinstance(exc, VerificationError) else "live_rehearsal_io_error"}
    print(canonical(report).decode())
    return 0 if report["status"] == "passed" else 2


if __name__ == "__main__":
    raise SystemExit(main())
