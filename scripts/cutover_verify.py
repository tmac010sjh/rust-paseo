#!/usr/bin/env python3
"""Offline-only cutover prototype. Contract: docs/prd/rp-4c-cutover-readiness-pack.md.

No production home input, daemon execution, external connection or service control.
The only mutable routing state belongs to a TemporaryDirectory owned by this process.
"""
from __future__ import annotations

import argparse
import base64
from contextlib import contextmanager
from dataclasses import dataclass
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path, PurePosixPath
import socket
import stat
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
CORPUS = ROOT / "tests/fixtures/cutover/synthetic_home.json"
PENDING_GATES = [
    "rust_storage_load_and_writeback",
    "rp-4a-node-client-compat-e2e",
    "rp-4b-high-concurrency-bench",
    "official_app_and_isolated_relay",
    "live_endpoint_rollback_and_write_preservation",
]
MAX_FILE_BYTES = 8 * 1024 * 1024
ROLLBACK_BUDGET_MS = 10_000


class VerificationError(Exception):
    """Only fixed codes may cross the CLI boundary; never interpolate file data."""


class SafeArgumentParser(argparse.ArgumentParser):
    def error(self, _message):
        raise VerificationError("invalid_arguments")


def require(condition: bool, code: str) -> None:
    if not condition:
        raise VerificationError(code)


def canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, ensure_ascii=False, separators=(",", ":"),
                      allow_nan=False).encode("utf-8")


def digest(value: object) -> str:
    return hashlib.sha256(canonical(value)).hexdigest()


def parse_json(data: bytes) -> object:
    def unique(pairs):
        result = {}
        for key, value in pairs:
            require(key not in result, "duplicate_json_key")
            result[key] = value
        return result

    def invalid_constant(_value):
        raise VerificationError("non_finite_json")

    def finite_float(value):
        number = float(value)
        require(math.isfinite(number), "non_finite_json")
        return number

    try:
        return json.loads(data, object_pairs_hook=unique, parse_constant=invalid_constant,
                          parse_float=finite_float)
    except (ValueError, UnicodeError, RecursionError) as exc:
        raise VerificationError("invalid_json") from exc


def relative_path(value: str) -> Path:
    require(isinstance(value, str) and bool(value), "unsafe_relative_path")
    path = PurePosixPath(value)
    require(not path.is_absolute() and value == path.as_posix()
            and not any(part in {"..", ".paseo"} for part in path.parts)
            and "\\" not in value and "\x00" not in value
            and bool(path.parts), "unsafe_relative_path")
    return Path(*path.parts)


def no_link_path(path: Path) -> Path:
    """Reject links in every existing component, including the supplied root."""
    absolute = Path(os.path.abspath(path))
    require(".paseo" not in absolute.parts, "production_home_forbidden")
    for component in (absolute, *absolute.parents):
        try:
            require(not stat.S_ISLNK(component.lstat().st_mode), "symlink_forbidden")
        except FileNotFoundError:
            continue
    return absolute


def metadata(info: os.stat_result) -> tuple:
    return (info.st_dev, info.st_ino, info.st_mode, info.st_size,
            info.st_mtime_ns, info.st_ctime_ns, info.st_nlink)


def read_regular(path: Path) -> bytes:
    no_link_path(path)
    # NONBLOCK prevents an unexpected FIFO from blocking before fstat rejects it.
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(fd, "rb") as stream:
        before = os.fstat(stream.fileno())
        require(stat.S_ISREG(before.st_mode), "special_file_forbidden")
        require(before.st_nlink == 1, "hardlink_forbidden")
        require(before.st_size <= MAX_FILE_BYTES, "file_too_large")
        data = stream.read(MAX_FILE_BYTES + 1)
        require(len(data) <= MAX_FILE_BYTES, "file_too_large")
        require(metadata(before) == metadata(os.fstat(stream.fileno())), "source_changed")
    return data


@dataclass(frozen=True)
class Inventory:
    entries: dict
    attributes: dict

    @property
    def sha256(self) -> str:
        return digest(self.entries)

    def summary(self) -> dict:
        files = [entry for entry in self.entries.values() if entry["kind"] == "file"]
        return {"files": len(files), "directories": len(self.entries) - len(files),
                "bytes": sum(entry["bytes"] for entry in files), "manifest_sha256": self.sha256}


class Sandbox:
    """All input homes and routing writes must stay inside this owned private root."""

    def __init__(self):
        self._temporary = tempfile.TemporaryDirectory(prefix="paseo-cutover-")
        self.root = no_link_path(Path(self._temporary.name))

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        self._temporary.cleanup()

    def path(self, path: Path) -> Path:
        absolute = no_link_path(path)
        require(absolute.is_relative_to(self.root) and absolute != self.root,
                "outside_owned_sandbox")
        return absolute

    def read_json(self, path: Path) -> object:
        return parse_json(read_regular(self.path(path)))

    def new_file(self, path: Path, data: bytes) -> None:
        path = self.path(path)
        path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())

    def atomic_json(self, path: Path, value: object) -> None:
        path = self.path(path)
        require(path.parent.is_dir(), "missing_parent")
        if path.exists():
            info = path.lstat()
            require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1, "unsafe_destination")
        fd, name = tempfile.mkstemp(prefix=".cutover-", dir=path.parent)
        temporary = Path(name)
        try:
            with os.fdopen(fd, "wb") as stream:
                stream.write(canonical(value) + b"\n")
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, path)
            self.sync_directory(path.parent)
        finally:
            temporary.unlink(missing_ok=True)

    def sync_directory(self, directory: Path) -> None:
        directory = no_link_path(directory)
        require(directory.is_relative_to(self.root), "outside_owned_sandbox")
        fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def inventory(self, home: Path) -> Inventory:
        home = self.path(home)
        require(home.is_dir(), "missing_home")
        entries, attributes = {}, {".": metadata(home.lstat())}

        def walk_error(_error):
            raise VerificationError("snapshot_walk_failed")

        for current, directories, files in os.walk(home, followlinks=False, onerror=walk_error):
            for name in sorted(directories + files):
                path = Path(current) / name
                relative = path.relative_to(home).as_posix()
                relative_path(relative)
                info = path.lstat()
                require(not stat.S_ISLNK(info.st_mode), "symlink_forbidden")
                if stat.S_ISDIR(info.st_mode):
                    entries[relative] = {"kind": "dir"}
                else:
                    require(stat.S_ISREG(info.st_mode), "special_file_forbidden")
                    data = read_regular(path)
                    require(metadata(info) == metadata(path.lstat()), "source_changed")
                    entries[relative] = {"kind": "file", "bytes": len(data),
                                         "sha256": hashlib.sha256(data).hexdigest()}
                attributes[relative] = metadata(info)
        return Inventory(entries, attributes)

    def materialize(self, corpus: dict, name: str = "source-home") -> Path:
        require(corpus.get("schema_version") == 1 and corpus.get("synthetic") is True,
                "synthetic_corpus_required")
        home = self.path(self.root / relative_path(name))
        home.mkdir(mode=0o700)
        for directory in corpus.get("empty_dirs", []):
            self.path(home / relative_path(directory)).mkdir(mode=0o700, parents=True, exist_ok=True)
        for relative, entry in corpus["files"].items():
            path = home / relative_path(relative)
            encoding, value = entry["encoding"], entry["value"]
            if encoding == "json":
                data = canonical(value) + b"\n"
            elif encoding == "text":
                data = value.encode("utf-8")
            elif encoding == "base64":
                data = base64.b64decode(value, validate=True)
            else:
                raise VerificationError("unknown_fixture_encoding")
            self.new_file(path, data)
        return home

    def clone(self, source: Path, destination: Path) -> Inventory:
        source, destination = self.path(source), self.path(destination)
        require(not destination.is_relative_to(source) and not source.is_relative_to(destination),
                "overlapping_homes")
        before = self.inventory(source)
        destination.mkdir(mode=0o700)
        # Directories sort before their own children, retaining empty directories too.
        for relative, entry in sorted(before.entries.items()):
            target = destination / relative_path(relative)
            if entry["kind"] == "dir":
                target.mkdir(mode=0o700)
            else:
                self.new_file(target, read_regular(source / relative))
        after = self.inventory(source)
        require(before == after, "source_changed")
        require(before.entries == self.inventory(destination).entries, "snapshot_mismatch")
        return before

    def seal(self, home: Path) -> None:
        home = self.path(home)
        self.inventory(home)  # Reject links before chmod can follow anything.
        for current, _directories, files in os.walk(home, topdown=False):
            for name in files:
                (Path(current) / name).chmod(0o400)
            Path(current).chmod(0o500)


# This is a deliberately bounded projection of the synthetic fixture, not the Rust loader
# or a complete replacement for Node's schemas. Raw byte fidelity is checked separately.
def preview_home(sandbox: Sandbox, home: Path) -> dict:
    inventory = sandbox.inventory(home)
    config = sandbox.read_json(home / "config.json")
    require(isinstance(config, dict) and config.get("version") == 1, "invalid_config")
    daemon = config.get("daemon", {})
    require(daemon.get("listen") == "127.0.0.1:0"
            and daemon.get("relay", {}).get("enabled") is False,
            "unsafe_fixture_network_config")
    require(config.get("agents", {}).get("resumeOnStartup") is False
            and config.get("pluginsEnabled") is False, "unsafe_fixture_execution_config")
    # Node normalizes legacy allowedHosts to hostnames at the parse boundary.
    config = parse_json(canonical(config))
    daemon = config["daemon"]
    allowed = daemon.pop("allowedHosts", None)
    if "hostnames" not in daemon and allowed is not None:
        daemon["hostnames"] = allowed
    keypair = sandbox.read_json(home / "daemon-keypair.json")
    require(keypair.get("v") == 2, "invalid_keypair")
    for field in ("publicKeyB64", "secretKeyB64"):
        try:
            require(len(base64.b64decode(keypair[field], validate=True)) == 32, "invalid_keypair")
        except (ValueError, KeyError, TypeError) as exc:
            raise VerificationError("invalid_keypair") from exc
    for name in ("server-id", "local-credential"):
        require(bool(read_regular(sandbox.path(home / name)).strip()), "missing_identity")

    def registry(name, identity, fields):
        rows = sandbox.read_json(home / "projects" / (name + ".json"))
        require(isinstance(rows, list), "invalid_registry")
        projected, seen = [], set()
        for row in rows:
            require(isinstance(row, dict) and all(field in row for field in fields), "invalid_registry")
            require(isinstance(row[identity], str) and row[identity] not in seen, "duplicate_registry_id")
            seen.add(row[identity])
            projected.append({field: row[field] for field in fields})
        return sorted(projected, key=lambda row: row[identity])

    projects = registry("projects", "projectId", ("projectId", "rootPath", "kind", "displayName", "archivedAt"))
    workspaces = registry("workspaces", "workspaceId",
                          ("workspaceId", "projectId", "cwd", "kind", "displayName", "archivedAt", "metadata"))
    project_ids, workspace_ids = {p["projectId"] for p in projects}, {w["workspaceId"] for w in workspaces}
    require(all(w["projectId"] in project_ids for w in workspaces), "dangling_project")
    agents, seen = [], set()
    for relative, entry in sorted(inventory.entries.items()):
        path = PurePosixPath(relative)
        if path.parts[0] != "agents" or path.suffix != ".json" or entry["kind"] != "file":
            continue
        require(len(path.parts) in {2, 3}, "unsupported_agent_depth")
        row = sandbox.read_json(home / relative)
        require(isinstance(row, dict) and all(isinstance(row.get(field), str)
                for field in ("id", "provider", "cwd", "createdAt", "updatedAt")), "invalid_agent")
        require(row["id"] not in seen, "duplicate_agent_id")
        seen.add(row["id"])
        require(not row.get("workspaceId") or row["workspaceId"] in workspace_ids, "dangling_workspace")
        agent_config = row.get("config")
        if agent_config is not None:
            require(isinstance(agent_config, dict), "invalid_agent_config")
            agent_config = dict(agent_config)
            legacy = agent_config.pop("featureValues", None)
            if legacy:
                agent_config["providerOptions"] = {**legacy, **(agent_config.get("providerOptions") or {})}
        agents.append({"id": row["id"], "provider": row["provider"], "cwd": row["cwd"],
                       "workspaceId": row.get("workspaceId"), "lastStatus": row.get("lastStatus", "closed"),
                       "labels": row.get("labels", {}), "metadata": row.get("metadata", {}),
                       "config": agent_config, "archivedAt": row.get("archivedAt")})
    return {"config": config, "projects": projects, "workspaces": workspaces,
            "agents": sorted(agents, key=lambda row: row["id"])}


class RoutingDrill:
    """Durable single-file route model; deliberately has no live routing adapter."""

    def __init__(self, sandbox: Sandbox):
        self.sandbox = sandbox
        self.directory = sandbox.path(sandbox.root / "routing")
        self.directory.mkdir(mode=0o700)
        self.route = self.directory / "route.json"
        self.journal = self.directory / "rollback.json"
        sandbox.new_file(self.directory / "lock", b"")
        self.sockets = []
        try:
            for _ in range(2):
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                self.sockets.append(sock)
                sock.bind(("127.0.0.1", 0))
                require(sock.getsockname()[1] != 6767, "production_port_forbidden")
            self.original = {"schema_version": 1, "generation": 0, "active": "node",
                             "endpoint": f"127.0.0.1:{self.sockets[0].getsockname()[1]}"}
            self.candidate = {"schema_version": 1, "generation": 1, "active": "rust",
                              "endpoint": f"127.0.0.1:{self.sockets[1].getsockname()[1]}"}
            sandbox.atomic_json(self.route, self.original)
        except BaseException:
            self.close()
            raise

    def close(self):
        for sock in self.sockets:
            sock.close()

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        self.close()

    @contextmanager
    def locked(self):
        path = self.sandbox.path(self.directory / "lock")
        fd = os.open(path, os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "r+b") as stream:
            require(stat.S_ISREG(os.fstat(stream.fileno()).st_mode)
                    and os.fstat(stream.fileno()).st_nlink == 1, "unsafe_lock")
            # No unbounded wait can consume the ten-second rollback budget.
            deadline = time.monotonic() + 1
            while True:
                try:
                    fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    require(time.monotonic() < deadline, "routing_busy")
                    time.sleep(0.005)
            try:
                yield
            finally:
                fcntl.flock(stream, fcntl.LOCK_UN)

    def rollback_plan(self) -> dict:
        return {"schema_version": 1, "original": self.original, "candidate": self.candidate,
                "original_sha256": digest(self.original), "candidate_sha256": digest(self.candidate)}

    def switch(self):
        with self.locked():
            # JSON state must preserve types: Python equality treats false/0/0.0 as equal.
            require(canonical(self.sandbox.read_json(self.route)) == canonical(self.original), "stale_route")
            # Rollback plan is durable before any active-state mutation.
            self.sandbox.atomic_json(self.journal, self.rollback_plan())
            self.sandbox.atomic_json(self.route, self.candidate)
            require(canonical(self.sandbox.read_json(self.route)) == canonical(self.candidate),
                    "switch_not_applied")

    def rollback(self) -> float:
        started = time.monotonic()
        with self.locked():
            plan = self.sandbox.read_json(self.journal)
            require(canonical(plan) == canonical(self.rollback_plan()), "invalid_rollback_plan")
            original, candidate = canonical(self.original), canonical(self.candidate)
            current = canonical(self.sandbox.read_json(self.route))
            require(current in (original, candidate), "stale_route")
            if current != original:
                self.sandbox.atomic_json(self.route, plan["original"])
            else:
                # Our writer fsyncs the file before rename. A previous rollback may
                # have renamed successfully but failed its directory fsync; retry
                # that durability barrier even when the visible state is original.
                self.sandbox.sync_directory(self.directory)
            require(canonical(self.sandbox.read_json(self.route)) == original, "rollback_not_restored")
        elapsed_ms = (time.monotonic() - started) * 1000
        require(elapsed_ms < ROLLBACK_BUDGET_MS, "rollback_budget_exceeded")
        return elapsed_ms


def load_corpus() -> dict:
    corpus = parse_json(read_regular(CORPUS))
    require(isinstance(corpus, dict), "invalid_corpus")
    return corpus


def run_rehearsal() -> dict:
    with Sandbox() as sandbox:
        source = sandbox.materialize(load_corpus())
        sandbox.seal(source)
        original = sandbox.inventory(source)
        snapshot, loaded = sandbox.root / "snapshot-home", sandbox.root / "load-home"
        sandbox.clone(source, snapshot)
        sandbox.seal(snapshot)
        snapshot_before = sandbox.inventory(snapshot)
        sandbox.clone(snapshot, loaded)
        before_load = sandbox.inventory(loaded)
        preview = preview_home(sandbox, loaded)
        require(preview == preview_home(sandbox, loaded), "unstable_projection")
        require(before_load == sandbox.inventory(loaded), "loader_modified_home")
        with RoutingDrill(sandbox) as drill:
            drill.switch()
            elapsed_ms = drill.rollback()
            drill.rollback()  # Retry must leave the exact same original route.
        require(original == sandbox.inventory(source), "source_changed")
        require(snapshot_before == sandbox.inventory(snapshot), "snapshot_changed")
        require(original.entries == sandbox.inventory(loaded).entries, "snapshot_mismatch")
        summary = original.summary()
        summary.update({kind: len(preview[kind]) for kind in ("agents", "projects", "workspaces")})
        return {
            "schema_version": 1, "status": "passed", "scope": "offline_rehearsal",
            "ready_for_production": False,
            "checks": {name: "passed" for name in (
                "synthetic_input_only", "source_unchanged", "snapshot_unchanged",
                "byte_exact_copy", "offline_metadata_projection", "atomic_route_model_switch",
                "route_model_rollback", "idempotent_rollback")},
            "snapshot": summary,
            "rollback": {"elapsed_ms": round(elapsed_ms, 3), "budget_ms": ROLLBACK_BUDGET_MS,
                         "restored": True, "measurement": "local_file_route_model_only"},
            "pending_gates": list(PENDING_GATES),
        }


def write_report(path: Path, report: dict) -> None:
    path = no_link_path(path)
    require(path.suffix == ".json", "report_requires_json_suffix")
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "wb") as stream:
        stream.write(canonical(report) + b"\n")
        stream.flush()
        os.fsync(stream.fileno())


def main(argv=None) -> int:
    parser = SafeArgumentParser(description=__doc__)
    parser.add_argument("--dry-run", action="store_true", required=True,
                        help="run synthetic offline rehearsal; no production mode exists")
    parser.add_argument("--report", type=Path, help="create a new sanitized JSON report (0600)")
    try:
        args = parser.parse_args(argv)
        report = run_rehearsal()
        if args.report:
            write_report(args.report, report)
    except (VerificationError, OSError, ValueError, KeyError, TypeError, AttributeError, RecursionError) as exc:
        report = {"schema_version": 1, "status": "failed", "scope": "offline_rehearsal",
                  "ready_for_production": False,
                  "error_code": str(exc) if isinstance(exc, VerificationError) else "io_or_fixture_error",
                  "checks": {}, "snapshot": {}, "rollback": {}, "pending_gates": list(PENDING_GATES)}
    print(json.dumps(report, ensure_ascii=False, sort_keys=True))
    return 0 if report["status"] == "passed" else 2


if __name__ == "__main__":
    raise SystemExit(main())
