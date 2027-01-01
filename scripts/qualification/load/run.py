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
from checks import TARGETS, evidence_checks, finite_tree, finalize, github_attempt, totals
from observe import DescendantError, run_observed
from release.pipeline import sha256, validate_artifact

SUMMARY_KEYS = ("suite", "run_id", "run_attempt", "total", "passed", "failed", "skipped", "ok")
BENCHMARK_FIELDS = ("schema_version", "backend", "measurement_kind", "round", "complete", "config",
                    "environment", "elapsed_seconds", "offered_rps", "throughput_rps", "requests", "streams",
                    "stream_diagnostics", "resources", "self_test_passed", "acceptance", "lifecycle",
                    "error", "failed_stage", "failed_backend")


# CI must reject these ELF bytes without reading local evidence files.
REQUIRED_FAILED_BINARIES = frozenset({
    "859c06202884b2b3642a6629d926ba2c6fd3fc3c5b104272c85a3ed161cf026f",
    "5f1cf1911469b350218a766611004c13b005508ecf68d4f0b5544772e9b36317",
    "89579e1bf5eff89ab190467e97cf5051362090b8b54a0d632c938dbc13bce776",
    "e13d7e192d68c92f43c4da9f86e6d6ec553a836a6f97f0facfeb0f4bdf893ebc",
    "2022f5c25f837416f9f88e5a2e324b7a492134cd6077c0c1fd5dfd8b1f778930",
    "c0afaf5730969bb9b17a53091a8ffbbce11ff2bf3d25e8644ec5f0238eb9fde3",
    "e1fabed99c263c8223d51a1e8600aeac9ec77b43bd11629dac99a72baec333d9",
    "0bbfb1f9fe46979c3cefc81681a1c8472a87ec861c20ac98318c2368da1c3476",
    "1e595fc75911ae64cc2be3ddd0daab10ad4d0b023671ab4dec8b73382bff2ae8",
})

# Measured by native CI. Pin the actual ELF bytes independently of the
# diagnostic files, which are not available to every public runner.
CI_FAILED_BINARIES = {
    "5fa2be333c4abf93fe95a513da6f36da5f789173df070b3d8ea89932bd5ad349":
        ("977e235c18b28d6019b5d8773296870f59416793", "aarch64-unknown-linux-gnu"),
    "9d749e3aa6d9d125b3f566d5c47252f2f8e57da430e57da667c34cf0c67bfad8":
        ("977e235c18b28d6019b5d8773296870f59416793", "x86_64-unknown-linux-gnu"),
    "623fe4c312b9c894968b95628b95c974d96f1e41f27a1d818d4e034b934527b9":
        ("4261fd8c7e55ebe20cf9ff526fd82dd4005f2c0d", "x86_64-unknown-linux-gnu"),
    "7f3f9c91c5ca89ebc6e6d626755b4849a2df08f8305f254f4d542c4c3b651506":
        ("4261fd8c7e55ebe20cf9ff526fd82dd4005f2c0d", "aarch64-unknown-linux-gnu"),
    "44b7a0873dbc2b4a5e99b1a0ee54d910b552e2fb831b3ed76c24c0fe1ea40eb3":
        ("1843dc397e2d52877a4c43ce12ae0f92053a4e9d", "aarch64-unknown-linux-gnu"),
    "b7d172c28656bd7b3a8de271951392d694fef58225235403ec2dbf407695921d":
        ("1843dc397e2d52877a4c43ce12ae0f92053a4e9d", "x86_64-unknown-linux-gnu"),
    "bd046fc36e726700325ef7c1d9e93b1abfd2b6a4a1a893d731b4bced0760c4e7":
        ("d342045f4917a079c1abc239af26060f4ba2c47d", "aarch64-unknown-linux-gnu"),
    "8b45b13e23de748c28459307ef700eb7a5fbf3939facaf0edb07f70cec1a56ab":
        ("d342045f4917a079c1abc239af26060f4ba2c47d", "x86_64-unknown-linux-gnu"),
    # Both files were measured in one rejected batch. The x86_64 load itself passed.
    "91922b13607c9be039a83bf856b2efd6568fbc10533a8758e20aade8f91b221e":
        ("d9b5fc6069046c7f0d3dcacdbf3e943debefdec1", "aarch64-unknown-linux-gnu"),
    "2f25b997c463ac38b2c3c3146e8286c960f5d83f65d022d683caffdbef236d30":
        ("d9b5fc6069046c7f0d3dcacdbf3e943debefdec1", "x86_64-unknown-linux-gnu"),
    # Both packages were measured. Only the aarch64 load passed in this batch.
    "f165aa81fd7255df2631445210ac8f2c78e34851707f3835acf18bc99cf676bb":
        ("e45bd8f8f7c4be534eb2fa9f1b1bb217e0594548", "aarch64-unknown-linux-gnu"),
    "b22b3bdc56d5e3f24fbce4b8f29ee13fb6c90fc1eb3c966f6caf2f2dc412ce82":
        ("e45bd8f8f7c4be534eb2fa9f1b1bb217e0594548", "x86_64-unknown-linux-gnu"),
    # The x86_64 load passed, the aarch64 load failed. Neither ELF can be reused.
    "437a0c97c193e872a990bd641e3cdc35d4456f26e8c2508b366d60e5344563fd":
        ("39be3848e0fd30187727212581b9557f302ded08", "aarch64-unknown-linux-gnu"),
    "a3ed5ba08db1cb73b3fb837137cf8dfaba5e753e71c44c927ab11c3a2deba136":
        ("39be3848e0fd30187727212581b9557f302ded08", "x86_64-unknown-linux-gnu"),
    # Both architectures missed the persistent per-operation P99 in the same batch.
    "474f0d8b67251023db38b5cb9317a7bd83db540acc1ebffa020bc3ff5a0a8167":
        ("d8ed2b2c712127da8ac49b5897cae7385f43720f", "aarch64-unknown-linux-gnu"),
    "a80925a79d498b8e4753bdd9183b96d37ee82ab7a98c97c3d226c5fe2e9dda5e":
        ("d8ed2b2c712127da8ac49b5897cae7385f43720f", "x86_64-unknown-linux-gnu"),
    # Only aarch64 passed load. The x86_64 workspace listing exceeded 50 ms.
    "3e5f811628914b29fb128ed1210872b9ac0f8c6e8c8a1bcd84c79cd4cc3f0f7d":
        ("3914376da035b5a477d1ecd142616436bc67b839", "aarch64-unknown-linux-gnu"),
    "125400a4e237ee2c85d43098fdbbb3dfbd1edcb0716f7fdbda66fad1dd41b685":
        ("3914376da035b5a477d1ecd142616436bc67b839", "x86_64-unknown-linux-gnu"),
    # ARM64 missed RSS stability and x86_64 missed workspace listing latency.
    "37cf2b50a5275c4cc95546961887e7d8c1be1e350c8a01880e78f67981a45d7f":
        ("c7a11272dfc3d76b6d0a21507b84fe2aa1d46304", "aarch64-unknown-linux-gnu"),
    "bb2302874a28c3841069c204d243b5032434d094bad8fff3e294243b1afb68ae":
        ("c7a11272dfc3d76b6d0a21507b84fe2aa1d46304", "x86_64-unknown-linux-gnu"),
    # Both targets missed workspace list latency. x86_64 also missed log latency.
    "59b83ddf64ede8180e59256f6e894db3693d89c0f6a918c8987177232e484fc1":
        ("bae2c225affc3ebc0c5d0f186aa4a199d81ec09d", "aarch64-unknown-linux-gnu"),
    "466a1d62b93f9e9358db413caac0cfb04095467960a01c4526dc8cab15c0c98f":
        ("bae2c225affc3ebc0c5d0f186aa4a199d81ec09d", "x86_64-unknown-linux-gnu"),
    # Only aarch64 passed load. The x86_64 workspace listing exceeded 50 ms.
    "0bf4efe10d3b6c8eb7c589b8369002b6387022b8a8c160d0585ade95e1f18979":
        ("5986f2025259fdba75e9a3cde702c761e89884a3", "aarch64-unknown-linux-gnu"),
    "aca70d24d8b5d63e35429f92a7b4879468f7dd13f27dea4c26e22ef9dba6a498":
        ("5986f2025259fdba75e9a3cde702c761e89884a3", "x86_64-unknown-linux-gnu"),
}


# These are tar.gz digests from native preflight, not the unknown CI ELF hashes.
WITHDRAWN_BATCH = ("52893267194", 1)
WITHDRAWN_ARCHIVES = frozenset({
    "084e7c0454f750dcc612500516924d78482dd0bfb69cd6d0660c4a81409d69b6",
    "a82be263b6e6c48f05e42ec1e6538ac7d96def3ece05be585d53422d68139238",
})


class WithdrawnCandidate(ValueError):
    """A known withdrawn batch or archive cannot be submitted again."""


class PreviouslyMeasuredBinary(ValueError):
    """The executable has already been measured in a rejected candidate round."""


def reject_measured_binary(digest, excluded=()):
    if digest in REQUIRED_FAILED_BINARIES or digest in CI_FAILED_BINARIES or digest in excluded:
        raise PreviouslyMeasuredBinary("previously_measured_binary")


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
    attempt = github_attempt(run, attempt)
    if attempt is None:
        raise ValueError("invalid_ci_run_identity")
    return run, attempt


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
            if (run_id, attempt) == WITHDRAWN_BATCH or archive_sha in WITHDRAWN_ARCHIVES:
                raise WithdrawnCandidate("withdrawn_candidate")
            # Check the exact bytes this process would launch, even for direct CI invocations.
            reject_measured_binary(binary_sha)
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
    except (PreviouslyMeasuredBinary, WithdrawnCandidate) as error:
        report.update(error=str(error), failed_stage=stage)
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
