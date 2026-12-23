#!/usr/bin/env python3
"""Offline validation and deployment helpers for Linux release bundles.

The manifest is deliberately self-contained: its artifact paths are relative to
its own directory, and validation never downloads, builds, or selects a default
installation root. Deployment is delegated to deploy.py after every target has
passed package preflight.
"""
from __future__ import annotations

import argparse
import gzip
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import platform
import re
import shutil
import stat
import struct
import sys
import tarfile
import tempfile
import time
import zlib
from typing import Any

_DEPLOY_PATH = Path(__file__).with_name("deploy.py")
_DEPLOY_SPEC = importlib.util.spec_from_file_location("release_pipeline_deploy", _DEPLOY_PATH)
if _DEPLOY_SPEC is None or _DEPLOY_SPEC.loader is None:
    raise ImportError("could not load release deployment helper")
deploy = importlib.util.module_from_spec(_DEPLOY_SPEC)
sys.modules[_DEPLOY_SPEC.name] = deploy
_DEPLOY_SPEC.loader.exec_module(deploy)

MANIFEST_VERSION = 1
BINARY = deploy.BINARY
TARGETS = {
    "aarch64": {"triple": "aarch64-unknown-linux-gnu", "machine": 183},
    "x86_64": {"triple": "x86_64-unknown-linux-gnu", "machine": 62},
}
REQUIRED_TARGETS = frozenset(TARGETS)
RELEASE_MEMBERS = frozenset({BINARY, "BUILD.txt", "LICENSE", "NOTICE"})
MAX_BINARY_SIZE = 512 * 1024 * 1024


class PipelineError(ValueError):
    """Invalid or unsafe release manifest/artifact."""


def sha256(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _regular_file(path: Path) -> bool:
    try:
        return stat.S_ISREG(path.lstat().st_mode)
    except OSError:
        return False


def _safe_archive_name(name: Any) -> str:
    if (not isinstance(name, str) or not name or name in (".", "..")
            or Path(name).name != name or "/" in name or "\\" in name
            or name.startswith(".") or "\x00" in name):
        raise PipelineError("artifact archive must be a plain filename")
    return name


def read_elf_sections(path: Path) -> tuple[dict, tuple[str, ...]]:
    """Read ELF64 section names without loading the executable into memory."""
    info = deploy.elf_info(path)
    with path.open("rb") as stream:
        header = stream.read(64)
        section_offset = struct.unpack_from("<Q", header, 40)[0]
        section_size, section_count, names_index = struct.unpack_from("<HHH", header, 58)
        if section_offset == 0 and section_count == 0 and names_index == 0:
            return info, ()
        # Do not turn a corrupt or unsupported table into a "stripped" report.
        # Extended section numbering needs section-zero decoding, not omission.
        if (section_offset < 64 or section_count == 0 or names_index == 0
                or names_index >= section_count or section_size < 64):
            raise PipelineError("invalid or unsupported ELF section table")
        if section_offset + section_size * section_count > path.stat().st_size:
            raise PipelineError("invalid ELF section table")
        headers = []
        for index in range(section_count):
            stream.seek(section_offset + index * section_size)
            raw = stream.read(64)
            if len(raw) != 64:
                raise PipelineError("truncated ELF section table")
            headers.append(struct.unpack("<IIQQQQIIQQ", raw))
        file_size = path.stat().st_size
        for row in headers:
            section_type, section_offset, section_bytes = row[1], row[4], row[5]
            # SHT_NOBITS sections (notably .bss) occupy memory, not file bytes.
            if section_type != 8 and section_offset + section_bytes > file_size:
                raise PipelineError("ELF section extends beyond the binary")
        names_header = headers[names_index]
        names_offset, names_size = names_header[4], names_header[5]
        if (names_header[1] != 3 or not 0 < names_size <= 16 * 1024 * 1024
                or names_offset + names_size > path.stat().st_size):
            raise PipelineError("invalid ELF section-name table")
        stream.seek(names_offset)
        names = stream.read(names_size)
        if not names.startswith(b"\0") or not names.endswith(b"\0"):
            raise PipelineError("invalid ELF section-name table delimiters")
        section_names = []
        for row in headers:
            start = row[0]
            if start >= len(names):
                raise PipelineError("ELF section name offset is out of bounds")
            end = names.find(b"\0", start)
            if end < 0:
                raise PipelineError("unterminated ELF section name")
            section_names.append(names[start:end].decode("ascii", "replace"))
    return info, tuple(section_names)


def inspect_binary(path: Path, target: str) -> dict[str, Any]:
    if target not in TARGETS:
        raise PipelineError(f"unsupported target: {target}")
    if not _regular_file(path):
        raise PipelineError("binary must be a regular file")
    info, sections = read_elf_sections(path)
    if info["machine"] != TARGETS[target]["machine"]:
        raise PipelineError(f"ELF machine does not match {TARGETS[target]['triple']}")
    if not os.access(path, os.X_OK):
        raise PipelineError("binary is not executable")
    symbols = ".symtab" in sections
    debug = any(name.startswith((".debug_", ".zdebug_")) for name in sections)
    return {
        "binary_size_bytes": path.stat().st_size,
        "binary_sha256": sha256(path),
        "elf_machine": info["machine"],
        "interpreter": info["interpreter"],
        "symbols_stripped": not symbols and not debug,
        "has_symbol_table": symbols,
        "has_debug_sections": debug,
    }


def _manifest_entries(manifest_path: Path) -> tuple[dict, list[dict]]:
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeError, json.JSONDecodeError) as error:
        raise PipelineError("manifest is unreadable or invalid JSON") from error
    if not isinstance(manifest, dict) or set(manifest) != {"version", "source_commit", "artifacts"}:
        raise PipelineError("manifest must contain exactly version, source_commit, artifacts")
    commit = manifest["source_commit"]
    if (type(manifest["version"]) is not int or manifest["version"] != MANIFEST_VERSION
            or not isinstance(commit, str) or not re.fullmatch(r"[0-9a-f]{40}", commit)):
        raise PipelineError("manifest version or full source commit is invalid")
    artifacts = manifest["artifacts"]
    if not isinstance(artifacts, list) or len(artifacts) != len(REQUIRED_TARGETS):
        raise PipelineError("manifest must describe exactly two Linux targets")
    seen_targets: set[str] = set()
    seen_archives: set[str] = set()
    resolved = []
    for item in artifacts:
        if not isinstance(item, dict) or set(item) != {"target", "triple", "archive", "binary", "sha256"}:
            raise PipelineError("artifact fields must be target, triple, archive, binary, sha256")
        target = item["target"]
        if not isinstance(target, str) or target not in TARGETS or target in seen_targets:
            raise PipelineError("manifest has an unsupported or duplicate target")
        if item["triple"] != TARGETS[target]["triple"]:
            raise PipelineError(f"target triple mismatch for {target}")
        if item["binary"] != BINARY:
            raise PipelineError(f"binary name mismatch for {target}")
        archive_name = _safe_archive_name(item["archive"])
        if archive_name in seen_archives:
            raise PipelineError("manifest has duplicate archive names")
        checksum = item["sha256"]
        if not isinstance(checksum, str) or not re.fullmatch(r"[a-f0-9]{64}", checksum):
            raise PipelineError("artifact SHA-256 must be 64 lowercase hex digits")
        path = manifest_path.parent / archive_name
        if not _regular_file(path):
            raise PipelineError(f"artifact is missing or not a regular file: {archive_name}")
        seen_targets.add(target)
        seen_archives.add(archive_name)
        resolved.append({**item, "path": path})
    if seen_targets != REQUIRED_TARGETS:
        raise PipelineError("manifest must cover aarch64 and x86_64")
    return manifest, resolved


class _HashTap:
    """Hash every byte read from one stable archive descriptor."""

    def __init__(self, stream: Any):
        self.stream = stream
        self.digest = hashlib.sha256()
        self.bytes_read = 0

    def read(self, size: int = -1) -> bytes:
        chunk = self.stream.read(size)
        if chunk:
            self.digest.update(chunk)
            self.bytes_read += len(chunk)
        return chunk


class _CountingReader:
    """Track decompressed tar bytes consumed by the streaming parser."""

    def __init__(self, stream: Any):
        self.stream = stream
        self.bytes_read = 0

    def read(self, size: int = -1) -> bytes:
        chunk = self.stream.read(size)
        self.bytes_read += len(chunk)
        return chunk


def _audit_archive(manifest: dict, artifact: dict, expected_sha256: str | None) -> dict:
    """Hash and validate one compressed archive through the same open stream."""
    path: Path = artifact["path"]
    try:
        with path.open("rb") as raw:
            tapped = _HashTap(raw)
            with gzip.GzipFile(fileobj=tapped, mode="rb") as compressed:
                decompressed = _CountingReader(compressed)
                with tarfile.open(fileobj=decompressed, mode="r|") as archive:
                    seen: dict[str, tarfile.TarInfo] = {}
                    last_data_end = 0
                    binary_path: Path | None = None
                    with tempfile.TemporaryDirectory(prefix="paseo-package-check-") as directory:
                        for member in archive:
                            if member.name in seen:
                                raise PipelineError("archive has unexpected, duplicate, or missing members")
                            seen[member.name] = member
                            last_data_end = max(last_data_end,
                                                member.offset_data + ((member.size + 511) // 512) * 512)
                            if member.name not in RELEASE_MEMBERS:
                                raise PipelineError("archive has unexpected, duplicate, or missing members")
                            limit = MAX_BINARY_SIZE if member.name == BINARY else (
                                4096 if member.name == "BUILD.txt" else 1024 * 1024
                            )
                            if (not member.isfile() or not 0 < member.size <= limit
                                    or (member.name == BINARY and not member.mode & 0o111)):
                                raise PipelineError("archive member type, size, or executable mode is invalid")
                            stream = archive.extractfile(member)
                            if stream is None:
                                raise PipelineError("archive member contents are unavailable")
                            if member.name == "BUILD.txt":
                                build_bytes = stream.read(4097)
                                build_lines = build_bytes.decode("utf-8", "strict").splitlines()
                                expected_build = (f"Source commit: {manifest['source_commit']}\n"
                                                  f"Target: {artifact['triple']}\n")
                                if (build_lines[:2] != expected_build.splitlines()
                                        or len(build_lines) not in (2, 3)
                                        or (len(build_lines) == 3
                                            and (not build_lines[2].startswith("Ref: ")
                                                 or not build_lines[2][5:]))):
                                    raise PipelineError("BUILD.txt does not match commit and target triple")
                            elif member.name == BINARY:
                                binary_path = Path(directory) / BINARY
                                with binary_path.open("wb") as output:
                                    shutil.copyfileobj(stream, output, length=1024 * 1024)
                                if binary_path.stat().st_size != member.size:
                                    raise PipelineError("truncated or oversized binary member")

                        if seen.keys() != RELEASE_MEMBERS or binary_path is None:
                            raise PipelineError(f"archive must contain {BINARY}, BUILD.txt, LICENSE and NOTICE")

                        # tarfile stops at its end markers; consume the entire
                        # decompressed stream, allowing only standard zero padding.
                        tail = archive.fileobj.read(1024 * 1024)
                        while tail:
                            if any(tail):
                                raise PipelineError("archive has non-padding data after tar end blocks")
                            tail = archive.fileobj.read(1024 * 1024)
                        if decompressed.bytes_read < last_data_end + 1024:
                            raise PipelineError("archive is missing complete tar end blocks")

                        binary_path.chmod(0o755)
                        details = inspect_binary(binary_path, artifact["target"])

            # GzipFile verifies CRC/trailer and rejects non-gzip trailing bytes
            # while reaching EOF. Drain the tapped descriptor too, so the digest
            # always covers the complete original archive through physical EOF.
            while tapped.read(1024 * 1024):
                pass
            digest = tapped.digest.hexdigest()
    except (tarfile.TarError, gzip.BadGzipFile, EOFError, OSError,
            UnicodeError, struct.error, zlib.error) as error:
        if isinstance(error, PipelineError):
            raise
        raise PipelineError(f"invalid release archive: {path.name}") from error
    if expected_sha256 is not None and digest != expected_sha256:
        raise PipelineError(f"archive SHA-256 mismatch: {path.name}")
    details.update(archive_size_bytes=tapped.bytes_read, archive_sha256=digest)
    return details


def validate_artifact(manifest: dict, artifact: dict) -> dict:
    return _audit_archive(manifest, artifact, artifact["sha256"])


def validate_release(manifest_path: Path) -> tuple[dict, list[dict]]:
    manifest_path = Path(manifest_path).resolve(strict=True)
    manifest, artifacts = _manifest_entries(manifest_path)
    for artifact in artifacts:
        artifact["inspection"] = validate_artifact(manifest, artifact)
    return manifest, artifacts


def make_manifest(source_commit: str, artifacts: dict[str, Path], output: Path) -> dict:
    """Create and validate the canonical manifest from both package outputs."""
    if not isinstance(source_commit, str) or not re.fullmatch(r"[0-9a-f]{40}", source_commit):
        raise PipelineError("source commit must be a full lowercase 40-digit SHA")
    if set(artifacts) != REQUIRED_TARGETS:
        raise PipelineError("manifest must cover exactly aarch64 and x86_64")
    output = Path(output)
    if output.is_symlink():
        raise PipelineError("manifest output must not be a symlink")
    output = output.resolve()
    entries = []
    manifest = {"version": MANIFEST_VERSION, "source_commit": source_commit, "artifacts": entries}
    for target in ("aarch64", "x86_64"):
        archive = Path(artifacts[target])
        if not _regular_file(archive):
            raise PipelineError("input archive must be a regular file")
        archive = archive.resolve(strict=True)
        if archive == output:
            raise PipelineError("manifest must not overwrite an input archive")
        if archive.parent != output.parent:
            raise PipelineError("archives and manifest must be in the same release directory")
        entry = {"target": target, "triple": TARGETS[target]["triple"],
                 "archive": _safe_archive_name(archive.name), "binary": BINARY,
                 "path": archive}
        details = _audit_archive(manifest, entry, None)
        entries.append({key: entry[key] for key in ("target", "triple", "archive", "binary")}
                       | {"sha256": details["archive_sha256"]})
    # Both archives passed complete one-open audits before the manifest is
    # atomically published; no independent hash or validation rescan is needed.
    write_report(output, manifest)
    return manifest


def build_tracking_report(manifest_path: Path, previous_path: Path | None = None) -> dict:
    manifest, artifacts = validate_release(manifest_path)
    previous = {}
    baseline_sha = None
    if previous_path is not None and Path(previous_path).exists():
        try:
            old_report = json.loads(Path(previous_path).read_text(encoding="utf-8"))
            previous = {item["target"]: item for item in old_report.get("artifacts", [])}
            baseline_sha = old_report.get("source_commit")
        except (OSError, ValueError, TypeError, KeyError):
            raise PipelineError("previous tracking report is invalid")
    report_artifacts = []
    for artifact in artifacts:
        details = artifact["inspection"]
        old = previous.get(artifact["target"], {})
        old_size = old.get("binary_size_bytes")
        delta = details["binary_size_bytes"] - old_size if isinstance(old_size, int) else None
        pct = (delta * 100 / old_size) if isinstance(old_size, int) and old_size > 0 else None
        report_artifacts.append({
            "target": artifact["target"], "triple": artifact["triple"],
            "archive": artifact["archive"], **details,
            "previous_binary_size_bytes": old_size,
            "binary_size_delta_bytes": delta, "binary_size_delta_percent": pct,
        })
    return {
        "report_version": 1, "generated_at_unix_ns": time.time_ns(),
        "source_commit": manifest["source_commit"], "baseline_source_commit": baseline_sha,
        "artifacts": report_artifacts,
    }


def write_report(path: Path, report: dict) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    # Never follow a pre-existing temporary symlink or share a staging file
    # between simultaneous writers in the same process.
    stream = tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent,
                                         prefix=f".{path.name}.", suffix=".tmp", delete=False)
    temporary = Path(stream.name)
    try:
        with stream:
            json.dump(report, stream, indent=2, sort_keys=True)
            stream.write("\n")
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def install_offline(manifest_path: Path, root: Path, service: Any | None = None) -> Path:
    """Validate all platform outputs before atomically installing this host's CLI."""
    manifest, artifacts = validate_release(manifest_path)
    machine = platform.machine()
    native = {"aarch64": "aarch64", "x86_64": "x86_64", "amd64": "x86_64"}.get(machine)
    if native is None:
        raise PipelineError(f"unsupported installation host: {machine}")
    target = next(item for item in artifacts if item["target"] == native)
    # deploy.install rechecks archive contents, ELF, interpreter, --version, and
    # --help with isolated HOME before changing current -> entry.
    deploy.Deployment(Path(root)).install(target["path"], target["sha256"],
                                           manifest["source_commit"], service)
    return Path(root) / "current" / BINARY


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    manifest = sub.add_parser("manifest", help="create and validate manifest from both package archives")
    manifest.add_argument("--source-commit", required=True)
    manifest.add_argument("--aarch64", type=Path, required=True)
    manifest.add_argument("--x86_64", type=Path, required=True)
    manifest.add_argument("--output", type=Path, required=True)
    validate = sub.add_parser("validate", help="validate manifest and both packages offline")
    validate.add_argument("manifest", type=Path)
    report = sub.add_parser("report", help="write binary size and symbol stripping report")
    report.add_argument("manifest", type=Path)
    report.add_argument("--previous", type=Path)
    report.add_argument("--output", type=Path, required=True)
    install = sub.add_parser("install", help="preflight both packages then install native package")
    install.add_argument("manifest", type=Path)
    install.add_argument("--root", type=Path, required=True)
    args = parser.parse_args()
    try:
        if args.command == "manifest":
            result = make_manifest(args.source_commit,
                                   {"aarch64": args.aarch64, "x86_64": args.x86_64}, args.output)
            print(json.dumps(result, indent=2))
        elif args.command == "validate":
            manifest, artifacts = validate_release(args.manifest)
            print(json.dumps({"source_commit": manifest["source_commit"],
                              "targets": [item["target"] for item in artifacts]}, indent=2))
        elif args.command == "report":
            result = build_tracking_report(args.manifest, args.previous)
            write_report(args.output, result)
            print(json.dumps(result, indent=2))
        else:
            print(install_offline(args.manifest, args.root))
        return 0
    except (PipelineError, deploy.DeployError, OSError, ValueError) as error:
        parser.exit(1, f"release pipeline failed: {type(error).__name__}: {error}\n")


if __name__ == "__main__":
    raise SystemExit(main())
