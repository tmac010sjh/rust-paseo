#!/usr/bin/env python3
"""Build a clean committed Rust snapshot for both Linux release architectures.

Cargo is always invoked through PATH's queued Cargo shim. Each target gets a
fresh temporary target directory; release artifacts are published only after
both builds, architecture checks, and native ARM64 and x86_64 QEMU smoke tests succeed.
"""
from __future__ import annotations

import argparse
import contextlib
import gzip
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import selectors
import shutil
import signal
import stat
import subprocess
import sys
import tarfile
import tempfile
import time
import tomllib
import uuid
from typing import Any

ROOT = Path(__file__).resolve().parents[3]
DEFAULT_TIMEOUT_SECONDS = 3600
RELEASE_QEMU = "/usr/local/libexec/rust-paseo-release/qemu-x86_64"
PIPELINE_PATH = ROOT / "scripts/release/pipeline.py"
SPEC = importlib.util.spec_from_file_location("cross_release_pipeline", PIPELINE_PATH)
if SPEC is None or SPEC.loader is None:
    raise ImportError("cannot load release pipeline")
pipeline = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = pipeline
SPEC.loader.exec_module(pipeline)

class CrossBuildError(RuntimeError):
    pass


@contextlib.contextmanager
def readonly_snapshot(root: Path):
    modes = {path: stat.S_IMODE(path.stat().st_mode) for path in root.rglob("*")}
    modes[root] = stat.S_IMODE(root.stat().st_mode)
    try:
        for path, mode in modes.items():
            path.chmod(mode & 0o555)
        yield
    finally:
        for path, mode in modes.items():
            try:
                path.chmod(mode | stat.S_IWUSR)
            except FileNotFoundError:
                pass


def sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def run_checked(command: list[str], *, cwd: Path, timeout: int = 30) -> str:
    result = subprocess.run(command, cwd=cwd, text=True, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, timeout=timeout, check=False)
    if result.returncode:
        raise CrossBuildError(f"command failed ({result.returncode}): {command!r}: {result.stderr[-2000:]}")
    return result.stdout.strip()


def resolve_commit(repo: Path, revision: str) -> str:
    commit = run_checked(["git", "rev-parse", "--verify", f"{revision}^{{commit}}"], cwd=repo)
    if not re.fullmatch(r"[0-9a-f]{40}", commit):
        raise CrossBuildError("revision did not resolve to a full commit")
    status = run_checked(["git", "status", "--porcelain=v1", "--untracked-files=all"], cwd=repo)
    if status:
        raise CrossBuildError("refusing dirty source tree (tracked or untracked files)")
    return commit


def project_version(snapshot: Path) -> str:
    with (snapshot / "Cargo.toml").open("rb") as stream:
        workspace = tomllib.load(stream)
    version = workspace.get("workspace", {}).get("package", {}).get("version")
    if not isinstance(version, str) or not version:
        raise CrossBuildError("workspace package version is missing")
    return version


def compile_queue_dir(repo: Path) -> Path:
    override = os.environ.get("RUST_PASEO_COMPILE_QUEUE_DIR")
    if override:
        return Path(override).resolve()
    # PATH's queued Cargo is installed from the main checkout, not the linked
    # worktree. Only observe its queue here; never create a per-worktree queue.
    common = run_checked(["git", "rev-parse", "--path-format=absolute", "--git-common-dir"], cwd=repo)
    return Path(common).parent / "target" / ".compile-queue"


def _queue_records(queue_dir: Path, pid: int) -> list[dict[str, Any]]:
    found = []
    for subdir in ("active", "waiters"):
        for path in (queue_dir / subdir).glob("*.json"):
            try:
                record = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                continue
            if record.get("pid") == pid:
                found.append(record)
    return found


def _terminate_process_tree(process: subprocess.Popen, grace_seconds: float = 6.0) -> None:
    """Stop a queued Cargo shim and give its own descendant cleanup a chance."""
    process_group = process.pid  # start_new_session makes the child its group leader.
    try:
        os.killpg(process_group, signal.SIGTERM)
    except ProcessLookupError:
        pass
    try:
        process.wait(timeout=grace_seconds)
    except subprocess.TimeoutExpired:
        pass
    # The shim may have exited while a compiler child ignored SIGTERM. Always
    # signal the group after the grace period rather than trusting the leader.
    try:
        os.killpg(process_group, signal.SIGKILL)
    except ProcessLookupError:
        pass
    process.wait()


def queued_build(cargo: str, snapshot: Path, target_dir: Path, triple: str,
                 queue_dir: Path, timeout: float) -> dict[str, Any]:
    if target_dir.exists():
        raise CrossBuildError("target directory was not fresh")
    target_dir.parent.mkdir(parents=True, exist_ok=True)
    command = [cargo, "build", "--release", "--locked", "-p", "paseo-cli", "--bin",
               "rust-paseo", "--target", triple, "-j", "2"]
    env = dict(os.environ)
    env.update(CARGO_INCREMENTAL="0", CARGO_TARGET_DIR=str(target_dir), CARGO_BUILD_JOBS="2",
               CARGO_QUEUE_PRIORITY="normal", CARGO_NET_OFFLINE="true")
    if env.get("RUST_PASEO_COMPILE_QUEUE_DIR"):
        # Resolve relative overrides before changing to the temporary snapshot.
        env["RUST_PASEO_COMPILE_QUEUE_DIR"] = str(queue_dir)
    if triple.startswith("x86_64"):
        linker = shutil.which("x86_64-linux-gnu-gcc")
        ar = shutil.which("x86_64-linux-gnu-ar")
        if linker is None or ar is None:
            raise CrossBuildError("x86_64-linux-gnu-gcc and x86_64-linux-gnu-ar are required")
        env["CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER"] = linker
        env["CC_x86_64_unknown_linux_gnu"] = linker
        env["AR_x86_64_unknown_linux_gnu"] = ar
    # The queue has a legitimate local-worker fast path. Do not request it here:
    # this independent release job must be visible in the real global queue.
    for key in ("SWARM_WORKTREE", "SWARM_SLOT_TARGET_DIR", "RUST_PASEO_QUEUE_ACTIVE",
                "RUST_PASEO_QUEUE_BYPASS", "RUST_PASEO_REAL_CARGO"):
        env.pop(key, None)
    started_ns = time.time_ns()
    process = subprocess.Popen(command, cwd=snapshot, env=env, stdin=subprocess.DEVNULL,
                               stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                               errors="replace", start_new_session=True)
    assert process.stdout is not None
    lines: list[str] = []
    records: list[dict[str, Any]] = []
    selector = selectors.DefaultSelector()
    selector.register(process.stdout, selectors.EVENT_READ)
    deadline = time.monotonic() + timeout
    status = None
    while True:
        records = _queue_records(queue_dir, process.pid) or records
        if process.poll() is not None:
            status = process.returncode
            ready = selector.select(0)
        else:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                _terminate_process_tree(process)
                selector.close()
                if process.stdout is not None:
                    process.stdout.close()
                raise CrossBuildError(f"queued cargo timed out after {timeout}s; process tree terminated: {command!r}")
            ready = selector.select(min(0.25, remaining))
        if ready:
            chunk = os.read(process.stdout.fileno(), 65536).decode(errors="replace")
            if chunk:
                lines.extend(chunk.splitlines())
            elif status is not None:
                break
        elif status is not None:
            break
    selector.close()
    output = "\n".join(lines)
    if not records:
        raise CrossBuildError("Cargo shim did not register this build in the global queue")
    if status:
        raise CrossBuildError(f"queued cargo failed ({status}): {output[-4000:]}")
    artifact = target_dir / triple / "release" / "rust-paseo"
    if (not artifact.is_file() or artifact.is_symlink() or not os.access(artifact, os.X_OK)
            or artifact.stat().st_mtime_ns < started_ns):
        raise CrossBuildError("fresh queued build did not produce an executable CLI")
    details = pipeline.inspect_binary(artifact, "aarch64" if triple.startswith("aarch64") else "x86_64")
    toolchain = run_checked([cargo, "--version"], cwd=snapshot)
    rustc = run_checked(["rustc", "-vV"], cwd=snapshot)
    tracked_env = ("CARGO_NET_OFFLINE", "RUSTFLAGS", "CARGO_ENCODED_RUSTFLAGS", "RUSTUP_TOOLCHAIN", "RUSTC",
                   "RUSTC_WRAPPER", "RUSTC_WORKSPACE_WRAPPER", "CARGO_PROFILE_RELEASE_LTO",
                   "CARGO_PROFILE_RELEASE_CODEGEN_UNITS", "CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER",
                   "CC_x86_64_unknown_linux_gnu", "AR_x86_64_unknown_linux_gnu")
    return {"job_id": str(process.pid), "pid": process.pid, "command": command,
            "cwd": str(snapshot), "target_dir": str(target_dir), "started_unix_ns": started_ns,
            "exit_code": status, "queue_records": records, "queue_output": output,
            "cargo_version": toolchain, "rustc_version": rustc,
            "build_environment": {key: env.get(key) for key in tracked_env},
            "artifact": str(artifact), "artifact_sha256": details["binary_sha256"],
            "artifact_size_bytes": details["binary_size_bytes"],
            "elf_machine": details["elf_machine"], "interpreter": details["interpreter"]}


def _add_member(archive: tarfile.TarFile, path: Path, arcname: str, mode: int) -> None:
    if not path.is_file() or path.is_symlink():
        raise CrossBuildError(f"package input is not a regular file: {path}")
    info = tarfile.TarInfo(arcname)
    info.size = path.stat().st_size
    info.mode = mode
    info.mtime = 0
    info.uid = info.gid = 0
    info.uname = info.gname = ""
    with path.open("rb") as stream:
        archive.addfile(info, stream)


def make_archive(binary: Path, snapshot: Path, commit: str, triple: str,
                 output: Path) -> dict[str, Any]:
    output.parent.mkdir(parents=True, exist_ok=True)
    build_txt = output.parent / f".{output.name}.BUILD.txt"
    build_txt.write_text(f"Source commit: {commit}\nTarget: {triple}\n", encoding="utf-8")
    try:
        # Avoid inheriting the wall clock and output basename in the gzip header.
        with (output.open("wb") as raw,
              gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0, compresslevel=9) as compressed,
              tarfile.open(fileobj=compressed, mode="w", format=tarfile.PAX_FORMAT) as archive):
            _add_member(archive, binary, pipeline.BINARY, 0o755)
            _add_member(archive, build_txt, "BUILD.txt", 0o644)
            for name in ("LICENSE", "NOTICE"):
                _add_member(archive, snapshot / name, name, 0o644)
    finally:
        build_txt.unlink(missing_ok=True)
    return {"path": str(output), "sha256": sha256(output), "size_bytes": output.stat().st_size}


def cli_smoke(binary: Path, version: str, deadline: float, *, qemu: str | None = None) -> dict[str, Any]:
    """Probe a trusted fresh build without forwarding provider or daemon settings."""
    results = []
    runner = "QEMU" if qemu else "native"
    prefix = [str(Path(qemu).absolute()), "-L", "/usr/x86_64-linux-gnu"] if qemu else []
    with tempfile.TemporaryDirectory(prefix="paseo-release-check-") as scratch:
        env = {"HOME": scratch, "PASEO_HOME": scratch, "PATH": "/usr/bin:/bin", "PI_OFFLINE": "1"}
        for argument in ("--version", "--help"):
            command = [*prefix, str(binary.absolute()), argument]
            result = subprocess.run(command, cwd=scratch, env=env, stdin=subprocess.DEVNULL,
                                    capture_output=True, text=True, errors="replace",
                                    timeout=_remaining_timeout(deadline, f"{runner} {argument}"))
            if result.returncode or not result.stdout.strip():
                raise CrossBuildError(f"{runner} {argument} smoke failed (exit {result.returncode})")
            first_line = result.stdout.splitlines()[0]
            if argument == "--version" and first_line != f"rust-paseo {version}":
                raise CrossBuildError(f"{runner} --version did not match rust-paseo workspace version")
            if argument == "--help" and "Usage:" not in result.stdout:
                raise CrossBuildError(f"{runner} --help output did not contain Usage:")
            results.append({"command": command, "exit_code": result.returncode,
                            "first_line": first_line,
                            "stdout_sha256": hashlib.sha256(result.stdout.encode()).hexdigest()})
    return {"qemu": qemu, "checks": results}


def _remaining_timeout(deadline: float, stage: str) -> float:
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise CrossBuildError(f"release pipeline deadline expired before {stage}")
    return remaining


def verify_packaged_artifact(record: dict, inspected: dict) -> None:
    """Bind the offline package inspection to the original queued build."""
    expected = {
        "binary_sha256": record["artifact_sha256"],
        "binary_size_bytes": record["artifact_size_bytes"],
        "elf_machine": record["elf_machine"],
        "archive_sha256": record["archive"]["sha256"],
        "archive_size_bytes": record["archive"]["size_bytes"],
        "archive": Path(record["archive"]["path"]).name,
    }
    for field, value in expected.items():
        if inspected[field] != value:
            raise CrossBuildError(f"{inspected['target']} package differs from queued build: {field}")


def build(repo: Path, revision: str, output: Path, cargo: str, qemu: str | None,
          timeout: int = DEFAULT_TIMEOUT_SECONDS) -> dict[str, Any]:
    if timeout <= 0:
        raise CrossBuildError("release pipeline timeout must be positive")
    deadline = time.monotonic() + timeout
    repo = repo.resolve(strict=True)
    output = output.resolve()
    commit = resolve_commit(repo, revision)
    if output.exists():
        raise CrossBuildError("output directory already exists; refusing stale release outputs")
    cargo_entry = repo / "scripts" / "cargo-queued"
    cargo_path = (str(cargo_entry) if cargo_entry.is_file() and os.access(cargo_entry, os.X_OK)
                  else shutil.which(cargo))
    if cargo_path is None:
        raise CrossBuildError("project queued Cargo entry is unavailable")
    # install.sh provisions a dedicated emulator: the stock Oracle image's
    # QEMU 8.2.2 can crash when starting an AMD64 Rust executable.
    if qemu is None:
        qemu = shutil.which(RELEASE_QEMU) or "qemu-x86_64-static"
    qemu_path = shutil.which(qemu)
    if qemu_path is None:
        raise CrossBuildError("QEMU x86_64 user emulator must be available on PATH")
    qdir = compile_queue_dir(repo)
    output.parent.mkdir(parents=True, exist_ok=True)
    work_parent = repo / "target" / "release-cross-jobs"
    work_parent.mkdir(parents=True, exist_ok=True)
    source_date = int(run_checked(["git", "show", "-s", "--format=%ct", commit], cwd=repo))
    evidence: dict[str, Any] = {
        "schema_version": 1, "run_id": str(uuid.uuid4()), "source_commit": commit,
        "source_tree": run_checked(["git", "rev-parse", f"{commit}^{{tree}}"], cwd=repo),
        "source_date_epoch": source_date, "version": None, "cargo": cargo_path,
        "qemu": qemu_path, "queue_dir": str(qdir), "targets": {},
    }
    with tempfile.TemporaryDirectory(prefix=f"{commit[:12]}-", dir=work_parent) as raw:
        work = Path(raw)
        snapshot = work / "source"
        snapshot.mkdir()
        archive = work / "source.tar"
        with archive.open("wb") as stream:
            subprocess.run(["git", "archive", "--format=tar", commit], cwd=repo,
                           stdout=stream, check=True)
        with tarfile.open(archive, "r:") as bundle:
            bundle.extractall(snapshot, filter="data")
        evidence["snapshot_archive_sha256"] = sha256(archive)
        with readonly_snapshot(snapshot):
            evidence["version"] = project_version(snapshot)
            staging = work / "release"
            staging.mkdir()
            for target, triple in pipeline.TARGETS.items():
                target_dir = work / f"target-{target}"
                record = queued_build(cargo_path, snapshot, target_dir, triple["triple"], qdir,
                                      _remaining_timeout(deadline, f"{target} build"))
                record["version"] = evidence["version"]
                record["source_commit"] = commit
                record["source_tree"] = evidence["source_tree"]
                binary = Path(record["artifact"])
                package = staging / f"rust-paseo-{target}.tar.gz"
                record["archive"] = make_archive(binary, snapshot, commit, triple["triple"], package)
                record["archive"]["path"] = str(output / package.name)
                evidence["targets"][target] = record
            evidence["native_smoke"] = cli_smoke(
                Path(evidence["targets"]["aarch64"]["artifact"]), evidence["version"], deadline)
            evidence["qemu_smoke"] = cli_smoke(
                Path(evidence["targets"]["x86_64"]["artifact"]), evidence["version"], deadline,
                qemu=qemu_path)
            manifest_path = staging / "release-manifest.json"
            pipeline.make_manifest(commit,
                                   {target: staging / f"rust-paseo-{target}.tar.gz" for target in pipeline.TARGETS},
                                   manifest_path)
            # build_tracking_report revalidates the complete manifest and both
            # archives. Compare those exact inspections, not an independent scan.
            report = pipeline.build_tracking_report(manifest_path)
            if report["source_commit"] != commit:
                raise CrossBuildError("manifest does not match the queued source commit")
            for item in report["artifacts"]:
                verify_packaged_artifact(evidence["targets"][item["target"]], item)
            evidence["manifest"] = str(output / manifest_path.name)
            evidence["build_report"] = str(output / "BUILD_REPORT.json")
            evidence["validated_targets"] = [item["target"] for item in report["artifacts"]]
            evidence["manifest_commit"] = report["source_commit"]
            report["build_execution"] = evidence
            pipeline.write_report(staging / "BUILD_REPORT.json", report)
            _remaining_timeout(deadline, "release publication")
            os.replace(staging, output)
    return evidence


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--revision", default="HEAD")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--cargo", default="cargo")
    parser.add_argument("--qemu", help="override the release emulator or PATH qemu-x86_64-static")
    parser.add_argument("--timeout", type=int, default=DEFAULT_TIMEOUT_SECONDS,
                        help="total seconds including queue waits and both builds (default: %(default)s)")
    args = parser.parse_args()
    try:
        result = build(ROOT, args.revision, args.output, args.cargo, args.qemu, args.timeout)
    except (CrossBuildError, OSError, subprocess.SubprocessError, pipeline.PipelineError,
            tarfile.TarError, ValueError) as error:
        print(json.dumps({"error": type(error).__name__, "message": str(error),
                          "published": False}), file=sys.stderr)
        return 1
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0

if __name__ == "__main__":
    raise SystemExit(main())
