#!/usr/bin/env python3
"""Qualify exactly one native Linux archive with the real 300s benchmark."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import platform
import re
import shutil
import signal
import sys
import tarfile
import tempfile
import time
import uuid

ROOT = Path(__file__).resolve().parents[3]
SCRIPTS = ROOT / "scripts"
sys.path.insert(0, str(SCRIPTS))
from bench_audit_stream_integrity import unique_object
from checks import TARGETS, evidence_checks, finite_tree, finalize, totals
from observe import DescendantError, run_observed
from release.pipeline import sha256, validate_artifact

SUMMARY_KEYS = ("suite", "run_id", "run_attempt", "total", "passed", "failed", "skipped", "ok")
BENCHMARK_FIELDS = ("schema_version", "backend", "measurement_kind", "round", "complete", "config",
                    "environment", "elapsed_seconds", "offered_rps", "throughput_rps", "requests", "streams",
                    "stream_diagnostics", "resources", "self_test_passed", "acceptance", "lifecycle",
                    "error", "failed_stage", "failed_backend")


def native_target():
    machine = platform.machine().lower()
    target = f"{machine}-unknown-linux-gnu"
    if platform.system() != "Linux" or target not in TARGETS:
        raise ValueError("unsupported_native_host")
    return target, 183 if machine == "aarch64" else 62


def extract_archive(archive, commit, target, root):
    if target != native_target()[0]:
        raise ValueError("target_not_native")
    if not archive.is_file() or archive.is_symlink():
        raise ValueError("archive_not_regular")
    # Validate BUILD.txt, exact members, executable mode, ELF and gzip trailer
    # on a private snapshot. Never extract paths supplied by the tar file.
    snapshot = root / "candidate.tar.gz"
    shutil.copyfile(archive, snapshot)
    details = validate_artifact({"source_commit": commit}, {
        "path": snapshot, "target": TARGETS[target], "triple": target, "sha256": sha256(archive),
    })
    binary = root / "rust-paseo"
    with tarfile.open(snapshot, "r:gz") as bundle, binary.open("xb") as out:
        with bundle.extractfile("rust-paseo") as source:
            shutil.copyfileobj(source, out)
    if sha256(binary) != details["binary_sha256"]:
        raise ValueError("binary_does_not_match_archive")
    binary.chmod(0o500)
    return binary, details["archive_sha256"], details["binary_sha256"]


def run_id_and_attempt():
    run, attempt = os.getenv("GITHUB_RUN_ID"), os.getenv("GITHUB_RUN_ATTEMPT")
    if run is None and attempt is None and os.getenv("GITHUB_ACTIONS") != "true":
        return f"local-{uuid.uuid4()}", 1
    if (not all(re.fullmatch(r"[1-9][0-9]{0,19}", s or "") for s in (run, attempt))
            or int(attempt).bit_length() > 64):
        raise ValueError("invalid_ci_run_identity")
    return run, int(attempt)


def atomic_json(path, document):
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as stream:
        tmp = Path(stream.name)
        try:
            json.dump(document, stream, allow_nan=False, sort_keys=True)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
            os.replace(tmp, path)
        finally:
            tmp.unlink(missing_ok=True)


def load_json(path):
    if not path.is_file() or path.is_symlink() or not 0 < path.stat().st_size <= 64 * 1024**2:
        raise ValueError("invalid_report_file")
    value = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique_object)
    if not isinstance(value, dict) or not value or not finite_tree(value):
        raise ValueError("invalid_json_report")
    return value


def run_benchmark_cli(binary, output):
    if output.exists():
        raise ValueError("not_a_fresh_output")
    command = [sys.executable, "-B", str(SCRIPTS / "bench_high_concurrency.py"),
               "--backend", "rust", "--rust-binary", str(binary), "--duration", "300", "--output", str(output)]
    return run_observed(command, binary, ROOT)


def run_one(archive, sha, target, out):
    if archive.resolve() == out.resolve() or out.is_symlink():
        raise ValueError("unsafe_output")
    report = {"suite": "load", "sha": sha, "target": target, "archive_sha256": None,
              "origin": None, "run_id": None, "run_attempt": None, "started_unix_ns": time.time_ns(),
              "complete": False, "ok": False}
    stage = "identity"
    try:
        run_id, attempt = run_id_and_attempt()
        report.update(origin="local" if run_id.startswith("local-") else "github",
                      run_id=run_id, run_attempt=attempt)
        # Never leave a previous pass on disk during the run, even if interrupted.
        checks = evidence_checks(report, time.time_ns())
        atomic_json(out, {**report, "qualification_checks": checks, **totals(checks)})
        stage = "package"
        if not re.fullmatch("[0-9a-f]{40}", sha):
            raise ValueError("invalid_source_commit")
        with tempfile.TemporaryDirectory(prefix="rp13e-", dir="/tmp") as tmp:
            root = Path(tmp)
            binary, archive_sha, binary_sha = extract_archive(archive, sha, target, root)
            report.update(archive_sha256=archive_sha, package_binary_sha256=binary_sha)
            stage = "benchmark"
            output = root / "benchmark.json"
            code, observation = run_benchmark_cli(binary, output)
            report.update(benchmark_exit_code=code, observation=observation)
            benchmark = load_json(output)
            report.update({k: benchmark[k] for k in BENCHMARK_FIELDS if k in benchmark})
            report.update(benchmark_target=benchmark.get("target"))
            if "results" in benchmark:
                report["error"] = "not_a_single_result"
            stage = "recheck"
            report["bytes_unchanged"] = sha256(binary) == binary_sha and sha256(archive) == archive_sha
    except DescendantError as error:
        report.update(error="unreaped_descendants", complete=False,
                      observation={"no_orphans": False, "orphan_counts": error.counts})
    except (OSError, ValueError, RuntimeError, TypeError, KeyError, EOFError, tarfile.TarError):
        report.update(error=f"{stage}_failed", complete=False)
    atomic_json(out, finalize(report))
    return report


def interrupted(*_):
    raise KeyboardInterrupt


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--sha", required=True, help="40-hex source commit pinned in BUILD.txt")
    # Validate inside extract_archive so bad triples also replace stale evidence.
    parser.add_argument("--target", required=True, metavar="TARGET_TRIPLE")
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args(argv)
    signal.signal(signal.SIGTERM, interrupted)
    try:
        result = run_one(args.archive, args.sha, args.target, args.out)
    except (ValueError, OSError, RuntimeError, KeyboardInterrupt):
        return 2
    print(json.dumps({k: result[k] for k in SUMMARY_KEYS}, allow_nan=False))
    return 0 if result["ok"] is True else 1


if __name__ == "__main__":
    raise SystemExit(main())
