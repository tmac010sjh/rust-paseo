#!/usr/bin/env python3
"""Check a downloaded pair or build locally, then run one native load gate and controls."""
from __future__ import annotations

import argparse
import asyncio
import copy
from contextlib import contextmanager
from dataclasses import replace
import gzip
import io
import json
import os
from pathlib import Path
import platform
import re
import shlex
import shutil
import signal
import subprocess
import sys
import tarfile
import tempfile
import time
import tomllib

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
from bench_audit_stream_integrity import COUNTERS, FROZEN, STREAM_ERRORS, count, number
from benchlib.load import run_benchmark
from benchlib.model import BenchConfig, OPERATIONS, distribution
from benchlib.process import isolated_env
from benchlib.target import FixtureTarget
from checks import (CLI_CHILD_SCOPE, CLI_COLLECTOR_SCOPE, CLI_FAILURES, CLI_SCOPES, CLI_TOTALS,
                    MAX_AGE_NS, PROCESS_CHECKS, SYSTEM_TIME_FIELDS, TARGETS, THRESHOLDS, TIMEOUT_PHASES,
                    cli_scopes_match, github_attempt, lifecycle_clean, mapping, matches, peer_progress, rss_trend,
                    validate_report, warmup_accounted)
from diagnostics import stream_details, ws_timings
from observe import DescendantError, enable_subreaper, reap_leftovers, stop_child
from release.pipeline import BINARY, PipelineError, validate_artifact
from run import (CI_FAILED_BINARIES, REQUIRED_FAILED_BINARIES, SUMMARY_KEYS, WITHDRAWN_ARCHIVES, WITHDRAWN_BATCH, atomic_json,
                 extract_archive, load_json, native_target, reject_measured_binary, sha256, unique_object)


@contextmanager
def verification_guard():
    """Dedicated verify process only: never let detached grandchildren escape."""
    enable_subreaper()

    def interrupt(*_):
        # A second signal must not interrupt the bounded cleanup below.
        for sig in previous:
            signal.signal(sig, signal.SIG_IGN)
        raise KeyboardInterrupt

    previous = {sig: signal.getsignal(sig) for sig in (signal.SIGTERM, signal.SIGINT)}
    try:
        for sig in previous:
            signal.signal(sig, interrupt)
        yield
    finally:
        try:
            counts = reap_leftovers()
            if any(counts.values()):
                raise DescendantError("verification_orphans", counts)
        finally:
            for sig, handler in previous.items():
                signal.signal(sig, handler)


def run_child(command, env, *, timeout, capture=False):
    # subprocess.run kills on timeout, skipping run.py/benchmark SIGTERM cleanup.
    with subprocess.Popen(command, cwd=ROOT, env=env, stdin=subprocess.DEVNULL,
                          stdout=subprocess.PIPE if capture else subprocess.DEVNULL,
                          stderr=subprocess.DEVNULL, start_new_session=True) as child:
        try:
            stdout, _ = child.communicate(timeout=timeout)
        finally:
            stop_child(child, 25)  # inner driver has 10s plus up to 7s for adopted children
    return child.returncode, stdout


def git(*args):
    return subprocess.check_output(["git", *args], cwd=ROOT, text=True, stderr=subprocess.DEVNULL,
                                   timeout=15).strip()


def package_native(binary, snapshot, commit, target, archive):
    """Keep the deterministic local four-member format in public checkouts too."""
    build = f"Source commit: {commit}\nTarget: {target}\n".encode()
    with (archive.open("xb") as raw,
          gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0, compresslevel=9) as compressed,
          tarfile.open(fileobj=compressed, mode="w", format=tarfile.PAX_FORMAT) as bundle):
        for name, path in ((BINARY, binary), ("BUILD.txt", None),
                           ("LICENSE", snapshot / "LICENSE"), ("NOTICE", snapshot / "NOTICE")):
            if path is not None and (path.is_symlink() or not path.is_file()):
                raise ValueError("invalid_package_input")
            member = tarfile.TarInfo(name)
            member.mode = 0o755 if name == BINARY else 0o644
            member.size = path.stat().st_size if path else len(build)
            with (path.open("rb") if path else io.BytesIO(build)) as stream:
                bundle.addfile(member, stream)


def queued_cargo(repo):
    if any(os.getenv(flag, "").strip() == "1" for flag in
           ("RUST_PASEO_QUEUE_BYPASS", "RUST_PASEO_QUEUE_ACTIVE")):
        raise ValueError("queued_cargo_unavailable")
    queued = repo / "scripts/cargo-queued"
    if queued.is_file() and os.access(queued, os.X_OK):
        return str(queued)
    # A PATH cargo shim may pass through builds outside its managed checkout.
    # Prefer the explicit queue launcher for independent public checkouts.
    launcher = shutil.which("cargo-queued")
    if launcher:
        return launcher
    shim = shutil.which("cargo")
    if not shim or "build-queue" not in Path(shim).parts:
        raise ValueError("queued_cargo_unavailable")
    return shim


def built_candidate(stdout, source):
    for line in stdout.splitlines():
        if not line.startswith(b"{"):
            continue
        event = json.loads(line)
        if (event.get("reason") == "compiler-artifact" and event.get("executable") == str(source)
                and event.get("manifest_path") == str(ROOT / "crates/paseo-cli/Cargo.toml")
                and event.get("target", {}).get("name") == BINARY):
            return True
    return False


def dep_info_matches(source, checkout=ROOT):
    """Check the queued executable's Cargo dep-info before packaging the copy."""
    try:
        fields = shlex.split(source.with_suffix(".d").read_text())
    except (OSError, ValueError):
        return False
    if not fields or fields[0] != f"{source}:":
        return False
    inputs = [Path(name) for name in fields[1:]]
    roots = {checkout / "crates", checkout / "vendor", checkout / "sdk/rust"}
    return (checkout / "crates/paseo-cli/src/main.rs" in inputs
            and all(roots.intersection(path.resolve().parents) for path in inputs))


def build_environment(target_dir):
    # The PATH shim checks FORCE_LOCAL before dispatch. The repo queue
    # independently checks OFFLOAD. Both must select the local queue.
    # A shim-spawned shared cache server would be adopted by this verifier's
    # subreaper and then treated as a leaked child during final cleanup.
    return dict(os.environ, CARGO_INCREMENTAL="0", CARGO_BUILD_JOBS="3", CARGO_TARGET_DIR=str(target_dir),
                RUST_PASEO_ISOLATE_HEAVY_WORKTREES="0", RUST_PASEO_FORCE_LOCAL="1",
                RUST_PASEO_OFFLOAD="0", RUST_PASEO_DISABLE_SCCACHE="1")


BUILD_INPUTS = ("Cargo.toml", "Cargo.lock", "crates", "sdk/rust", "vendor", ".cargo")


def reject_unchanged_sources(commit, targets):
    """Only a veto. Different trees still require a byte-level check."""
    inputs = git("ls-tree", commit, "--", *BUILD_INPUTS)
    failed = {row["sha"] for row in measured_failures() if row["target"] in targets}
    failed.update(sha for sha, target in measured_ci_pairs().values() if target in targets)
    for sha in failed:
        try:
            previous = git("ls-tree", sha, "--", *BUILD_INPUTS)
        except subprocess.CalledProcessError:
            # A public/shallow checkout need not contain local development commits.
            continue
        if inputs == previous:
            raise ValueError("unchanged_failed_sources")


def build_package(root, commit, target):
    sources = (*BUILD_INPUTS, "LICENSE", "NOTICE")
    if git("status", "--porcelain", "--untracked-files=all", "--", *sources):
        raise ValueError("dirty_release_sources")
    common = Path(git("rev-parse", "--path-format=absolute", "--git-common-dir")).parent
    target_dir = Path(os.getenv("CARGO_TARGET_DIR") or common / "target/shared-dev").resolve()
    cargo = queued_cargo(common)
    reject_unchanged_sources(commit, {target})
    command = [cargo, "build", "--locked", "--offline", "--release", "-p", "paseo-cli", "--bin", BINARY,
               "--message-format=json"]
    code, stdout = run_child(command, build_environment(target_dir), timeout=3600, capture=True)
    if code:
        raise ValueError("queued_build_failed")
    # Another worktree may replace the shared release output after cargo exits.
    source = target_dir / "release/rust-paseo"
    if not built_candidate(stdout, source):
        raise ValueError("queued_artifact_missing")
    binary = root / "rust-paseo"
    before = source.stat()
    shutil.copyfile(source, binary)
    if (source.is_symlink() or not dep_info_matches(source)
            or sha256(source) != sha256(binary) or not os.path.samestat(source.stat(), before)
            or git("rev-parse", "HEAD") != commit or git("status", "--porcelain", "--", *sources)):
        raise ValueError("release_snapshot_changed")
    archive = root / "rust-paseo-native.tar.gz"
    package_native(binary, ROOT, commit, target, archive)
    return archive, sha256(binary)


def native_version(binary):
    root = binary.parent
    version = subprocess.check_output([binary, "--version"], cwd=root, timeout=15, text=True,
                                      env={"HOME": str(root), "PASEO_HOME": str(root), "PATH": "/usr/bin:/bin"},
                                      stderr=subprocess.DEVNULL).strip()
    with (ROOT / "Cargo.toml").open("rb") as manifest:
        expected = tomllib.load(manifest)["workspace"]["package"]["version"]
    if version != f"{BINARY} {expected}":
        raise ValueError("native_release_version_failed")
    return version


def within_invocation(report, before_ns, after_ns, elapsed_ns):
    """A recent local report can still predate this particular child process."""
    start, end = report.get("started_unix_ns"), report.get("finished_unix_ns")
    if not (count(start) and count(end) and before_ns <= start < end <= after_ns):
        return False
    if report.get("ok") is False:
        return True  # Preserve early package and benchmark failures for diagnostics.
    driver = number(mapping(report.get("observation")).get("driver_wall_seconds"))
    minimum = sum(FROZEN[k] for k in ("idle_seconds", "warmup", "duration"))
    return (report.get("ok") is True and driver is not None and end - start >= minimum * 10**9
            and minimum <= driver <= elapsed_ns / 10**9)


def run_qualification_cli(archive, commit, target, output, *, home=None):
    command = [sys.executable, "-B", str(HERE / "run.py"), "--archive", str(archive),
               "--sha", commit, "--target", target, "--out", str(output)]
    # This is local evidence even if a parent happens to have CI variables.
    env = {"PATH": "/usr/bin:/bin", "HOME": str(output.parent if home is None else home), "LANG": "C.UTF-8"}
    before_ns, monotonic_start = time.time_ns(), time.monotonic_ns()
    code, stdout = run_child(command, env, timeout=535, capture=True)
    elapsed_ns, after_ns = time.monotonic_ns() - monotonic_start, time.time_ns()
    report = load_json(output)
    if not within_invocation(report, before_ns, after_ns, elapsed_ns):
        raise ValueError("qualification_window_invalid")
    summary = json.loads(stdout, object_pairs_hook=unique_object)
    if (report.get("origin") != "local" or summary != {k: report[k] for k in SUMMARY_KEYS}
            or code != (0 if report.get("ok") is True else 1)):
        raise ValueError("qualification_summary_invalid")
    return report, code


def measured_failures(directory=HERE / "evidence"):
    """Historical local failures can only veto a run, never certify a package."""
    failures = []
    try:
        for path in directory.glob("local-*.json"):
            row = load_json(path)
            qualification = mapping(row.get("qualification"))
            total, passed, failed = (qualification.get(k) for k in ("total", "passed", "failed"))
            digest = row.get("package_binary_sha256")
            if not (row.get("suite") == qualification.get("suite") == "load"
                    and row.get("complete") is True and row.get("result") == "failed"
                    and row.get("target") in TARGETS
                    and qualification.get("ok") is False and str(qualification.get("run_id")).startswith("local-")
                    and all(count(n) for n in (total, passed, failed)) and total == passed + failed and failed > 0
                    and re.fullmatch("[a-f0-9]{40}", row.get("sha", "")) and path.stem.endswith("-" + row["sha"][:8])
                    and re.fullmatch("[a-f0-9]{64}", digest)):
                raise ValueError
            failures.append(row)
        if not REQUIRED_FAILED_BINARIES.issubset(row["package_binary_sha256"] for row in failures):
            raise ValueError
    except (OSError, ValueError, TypeError) as error:
        raise ValueError("invalid_local_evidence") from error
    return failures


def measured_ci_pairs(directory=HERE / "evidence"):
    """CI diagnostics veto reuse but never authorize local diagnostic execution."""
    binaries = {}
    try:
        for path in directory.glob("measured-ci-*.json"):
            row = load_json(path)
            packages = row["packages"]
            if (row["admissible"] is not False or not matches("[a-f0-9]{40}", row["sha"])
                    or github_attempt(row["run_id"], row["run_attempt"]) is None
                    or not isinstance(packages, dict) or set(packages) != set(TARGETS)):
                raise ValueError
            for target, package in packages.items():
                digest = package["binary_sha256"]
                if digest in binaries or CI_FAILED_BINARIES.get(digest) != (row["sha"], target):
                    raise ValueError
                binaries[digest] = (row["sha"], target)
        if binaries != CI_FAILED_BINARIES:
            raise ValueError
    except (KeyError, OSError, TypeError, ValueError) as error:
        raise ValueError("invalid_local_evidence") from error
    return binaries


def measured_binaries(directory=HERE / "evidence"):
    local = {row["package_binary_sha256"] for row in measured_failures(directory)}
    return local.union(measured_ci_pairs(directory))


def reject_withdrawn(run, attempt, digests):
    """Log-only evidence can veto a batch or archive, never supply its ELF."""
    seen = {}
    for path in (HERE / "evidence").glob("withdrawn-*.json"):
        for batch in load_json(path)["runs"]:
            packages = batch["packages"]
            identity = batch["run_id"], batch["run_attempt"]
            if (batch["withdrawn"] is not True or not isinstance(packages, dict) or set(packages) != set(TARGETS)
                    or not count(identity[1]) or github_attempt(*identity) is None or identity in seen):
                raise ValueError("invalid_local_evidence")
            archives = {item["archive_sha256"] for item in packages.values()}
            if (len(archives) != len(TARGETS)
                    or not all(matches("[a-f0-9]{64}", d) for d in archives)):
                raise ValueError("invalid_local_evidence")
            seen[identity] = archives
            if (run, attempt) == identity or archives & digests:
                raise ValueError("withdrawn_candidate")
    if seen.get(WITHDRAWN_BATCH) != WITHDRAWN_ARCHIVES:
        raise ValueError("invalid_local_evidence")


def candidate_pair(directory, root, commit, target, exclude_binary_sha256=None):
    """Bind both preflight identities to real packages before selecting the native copy."""
    identities = set()
    digests = {}
    for triple, arch in TARGETS.items():
        try:
            row = load_json(directory / f"preflight-{arch}.json")
        except (OSError, ValueError) as error:
            raise ValueError("invalid_candidate_identity") from error
        run = row.get("run_id")
        attempt = github_attempt(run, row.get("run_attempt"))
        digest = row.get("archive_sha256")
        if (attempt is None or row.get("sha") != commit or row.get("target") != triple
                or not matches("[a-f0-9]{64}", digest)):
            raise ValueError("invalid_candidate_identity")
        identities.add((run, attempt))
        digests[triple] = digest
    if len(identities) != 1 or len(set(digests.values())) != len(TARGETS):
        raise ValueError("candidate_pair_mismatch")
    (run, attempt), = identities
    reject_withdrawn(run, attempt, set(digests.values()))
    excluded = measured_binaries()
    if exclude_binary_sha256 is not None:
        excluded.add(exclude_binary_sha256)
    packages = {}
    native = root / "rust-paseo-native.tar.gz"
    for triple, arch in TARGETS.items():
        path = directory / f"rust-paseo-linux-{arch}.tar.gz"
        if not path.is_file() or path.is_symlink():
            raise ValueError("invalid_candidate_archive")
        if triple == target:
            shutil.copyfile(path, native)
            path = native
        try:
            details = validate_artifact({"source_commit": commit}, {
                "target": arch, "triple": triple, "path": path, "sha256": digests[triple],
            })
        except PipelineError as error:
            raise ValueError("invalid_candidate_archive") from error
        reject_measured_binary(details["binary_sha256"], excluded)
        packages[triple] = {k: details[k] for k in ("archive_sha256", "binary_sha256")}
    return native, {"run_id": run, "run_attempt": attempt, "packages": packages}


def reserve_evidence_dir(directory):
    try:
        directory.mkdir(mode=0o700)
        return directory.resolve(strict=True)
    except OSError as error:
        raise ValueError("invalid_evidence_directory") from error


def real_controls(root, archive, commit, target, *, exclude_binary_sha256=None):
    excluded = measured_binaries()
    if exclude_binary_sha256 is not None:
        excluded.add(exclude_binary_sha256)
    with tempfile.TemporaryDirectory(dir=root) as directory:
        binary, _, binary_sha = extract_archive(archive, commit, target, Path(directory))
        reject_measured_binary(binary_sha, excluded)
        version = native_version(binary)
    alternate = "x86_64" if target.startswith("aarch64") else "aarch64"
    for sha, triple in ((commit, f"{alternate}-unknown-linux-gnu"), ("0" * 40, target)):
        with tempfile.TemporaryDirectory(dir=root) as directory:
            try:
                extract_archive(archive, sha, triple, Path(directory))
            except ValueError:
                continue
            raise ValueError("wrong_package_accepted")
    return {"version": version, "wrong_target_rejected": True, "wrong_commit_rejected": True,
            **fixture_controls(root)}


FIXTURE_CHECKS = ("no_request_failures", "all_connections_streaming", "streams_intact",
                  "daemon_alive", "resource_samples_complete")


class FixtureFailure(ValueError):
    """Preserve bounded diagnostics after deleting a failed control's temporary root."""
    def __init__(self, reason, row, code=None):
        super().__init__(reason)
        acceptance = mapping(row.get("acceptance"))
        checks = mapping(acceptance.get("checks"))
        requests = mapping(row.get("requests"))

        def counters(item, keys):
            item = mapping(item)
            return {key: item[key] if count(item.get(key)) else None for key in keys}

        self.details = {
            "exit_code": code, "cleaned": lifecycle_clean(row),
            "self_test_passed": row.get("self_test_passed") is True,
            "eligible": acceptance.get("eligible") is True,
            "passed": acceptance.get("passed") is True,
            "failed_checks": [k for k in FIXTURE_CHECKS if checks.get(k) is not True],
            "requests": {k: counters(requests.get(k), COUNTERS)
                         for k in ("persistent", "cli", "cold_start")},
            "stream_errors": counters(row.get("streams"), STREAM_ERRORS),
        }
        self.add_note(json.dumps(self.details, allow_nan=False))


def fixture_rejected(row, failed_check=None):
    """An unrelated error or absent release fields do not prove a negative control."""
    audit = validate_report(row)
    acceptance = row["acceptance"]
    return (row["backend"] == "fixture" and row["measurement_kind"] == "fixture_self_test"
            and row["self_test_passed"] is (failed_check is None) and lifecycle_clean(row)
            and acceptance["eligible"] is False and acceptance["passed"] is False
            and set(acceptance["checks"]) == set(FIXTURE_CHECKS)
            and all(acceptance["checks"][k] is (k != failed_check) for k in FIXTURE_CHECKS)
            and audit["ok"] is False and all(audit["checks"][k] is False for k in
                                             ("real_release", "eligible", "acceptance_passed")))


def fixture_controls(root):
    """Exercise real offline negatives independently of the sole native round."""
    quick_path = root / "quick-fixture.json"
    command = [sys.executable, "-B", str(ROOT / "scripts/bench_high_concurrency.py"),
               "--quick", "--output", str(quick_path)]
    code, _ = run_child(command, isolated_env(root), timeout=45)
    fixture = load_json(quick_path)
    if (code != 0 or fixture["complete"] is not True or fixture["config"] != BenchConfig.quick().to_dict()
            or not fixture_rejected(fixture) or any((root / "tmp").glob("rust-paseo-bench-*"))):
        raise FixtureFailure("quick_fixture_negative_failed", fixture, code)
    config = replace(BenchConfig.quick(), duration=.6, warmup=0, idle_seconds=.1,
                     connections=2, agents=1, cold_runs=1, short_rate=10)
    gap = asyncio.run(run_benchmark(FixtureTarget(gap_every=2), config))
    if (not fixture_rejected(gap, "streams_intact") or gap["streams"]["gaps"] <= 0
            or any(gap["streams"][k] != 0 for k in ("duplicates", "out_of_order", "invalid", "errors"))):
        raise FixtureFailure("stream_gap_negative_failed", gap)
    bad = asyncio.run(run_benchmark(FixtureTarget(fail_operation="logs"), config))
    if not fixture_rejected(bad, "no_request_failures"):
        raise FixtureFailure("response_negative_failed", bad)
    failures = {}
    # With this fixed injection schedule logs occur at t=0 (both), t=0.4 (CLI).
    for kind, expected in (("persistent", 1), ("cli", 2)):
        aggregate = bad["requests"][kind]
        logs = bad["requests"][f"{kind}.logs"]
        offered = logs["offered"]
        if (offered != expected or logs["succeeded"] != 0
                or logs["latency_samples_ms"] or logs["service_samples_ms"]
                or any(b["errors"] != offered or b["error_codes"] != {"request_failed": offered}
                       or b["timeouts"] or b["overload"] or b["succeeded"] + offered != b["offered"]
                       for b in (logs, aggregate))):
            raise FixtureFailure("response_negative_failed", bad)
        failures[kind] = offered
    return {"quick_fixture_exit_zero_rejected": True, "detected_gaps": gap["streams"]["gaps"],
            "rejected_error_responses": failures, "fixtures_cleaned": True}


def negative_controls(report):
    """A failing real run must not mask a missed control: check the exact gate."""
    rejected = []

    def reject(case, key, mutate):
        changed = copy.deepcopy(report)
        mutate(changed)
        changed["ok"] = True
        changed["failed"] = 0
        audit = validate_report(changed)
        observed = audit["checks"][key] if key else audit.get("valid_document")
        if audit["ok"] or observed is not False:
            raise ValueError("negative_control_accepted")
        rejected.append(case)

    def boundary(case, threshold, mutate):
        def fake_green(row):
            mutate(row)
            row["acceptance"]["threshold_checks"][threshold] = True

        reject(case, f"threshold:{threshold}", fake_green)

    def latency_limit(bucket, limit):
        samples = bucket["latency_samples_ms"]
        samples[:] = [limit] * len(samples)
        bucket["latency"] = distribution(samples)

    def expire_round(row):
        # Preserve duration and ordering so an inverted clock cannot mask a missed age check.
        duration = row["finished_unix_ns"] - row["started_unix_ns"]
        row["finished_unix_ns"] = time.time_ns() - MAX_AGE_NS - 1
        row["started_unix_ns"] = row["finished_unix_ns"] - duration

    def overlapping_wait(row):
        # A legal last first event, but only one second left to wait for it.
        row["stream_diagnostics"]["by_subscription"]["49"]["first_event_after_ms"] = FROZEN["timeout"] * 1000
        life = row["lifecycle"]
        cold = sum(row["requests"]["cold_start"]["latency_samples_ms"]) / 1000
        life["total_wall_seconds"] = (life["startup_seconds"] + FROZEN["idle_seconds"] + cold + 1
                                      + FROZEN["warmup"] + row["elapsed_seconds"] + life["shutdown_seconds"])

    def cold_dispatch_gap(row):
        bucket = row["requests"]["cold_start"]
        samples = bucket["service_samples_ms"]
        samples[0] = bucket["latency_samples_ms"][0] / 2
        bucket["service"] = distribution(samples)

    def zero_service(row):
        # Keep the aggregate and per-operation pairs consistent, including ties.
        for name, bucket in row["requests"].items():
            if name.split(".")[0] == "cli":
                samples = bucket["service_samples_ms"]
                samples[:] = [0.] * len(samples)
                bucket["service"] = distribution(samples)

    def impossible_reader(row):
        # Preserve every aggregate so only the independent time bound can expose it.
        diag = row["stream_diagnostics"]
        whole = diag["whole_run"]
        n = 1_000_000
        delta = n - whole["by_connection"]["49"]
        diag["by_subscription"]["49"].update(last_seq=n, events=n)
        whole["by_connection"]["49"] = n
        whole["by_agent"]["9"] += delta
        whole["events"] += delta

    reject("quick", "integrity", lambda r: r["config"].update(duration=2.0))
    reject("float_connections", "integrity", lambda r: r["config"].update(connections=50.0))
    reject("fixture", "real_release", lambda r: r.update(backend="fixture", measurement_kind="fixture_self_test"))
    reject("short_window", "duration", lambda r: r.update(elapsed_seconds=299.999))
    reject("overlapping_first_event_wait", "duration", overlapping_wait)
    reject("missing_stream", "stream_integrity", lambda r: r["streams"]["by_connection"].pop("49", None))
    reject("impossible_reader", "stream_integrity", impossible_reader)
    reject("impossible_source", "stream_integrity",
           lambda r: r["stream_diagnostics"]["by_agent"]["9"]["source"].update(emitted=1_000_000))
    reject("boolean_reader", "stream_integrity",
           lambda r: r["stream_diagnostics"]["by_agent"]["1"].update(subscriptions=[True, 11, 21, 31, 41]))
    reject("missing_peer_progress", "offline_pi", lambda r: r["observation"].pop("peer_progress", None))
    if report["observation"].get("peer_progress"):
        reject("missing_peer_sample", "offline_pi", lambda r: r["observation"]["peer_progress"].pop(0))
    reject("startup_counted_as_load", "stream_integrity",
           lambda r: r.update(streams=r["stream_diagnostics"]["whole_run"]))
    requests = report["requests"]
    if requests["cli"]["service_samples_ms"]:
        reject("missing_sample", "integrity", lambda r: r["requests"]["cli"]["service_samples_ms"].pop())
        reject("zero_cli_service", "request_samples", zero_service)
    else:
        reject("missing_sample_group", "integrity", lambda r: r["requests"]["cli"].pop("service_samples_ms"))
    reject("wrong_offered", "integrity", lambda r: r["requests"]["persistent"].update(offered=14999))
    if any(report["requests"]["cold_start"]["latency_samples_ms"][:1]):
        reject("cold_dispatch_gap", "request_samples", cold_dispatch_gap)
    for op in OPERATIONS:
        key = f"persistent.{op}"
        if requests[key]["latency_samples_ms"]:
            boundary("boundary_p99", "persistent_each_operation_p99_lt_50ms",
                     lambda r: latency_limit(r["requests"][key], 50.))
            break
    boundary("boundary_idle", "idle_rss_lt_35mib", lambda r: r["resources"]["daemon_idle"].update(rss_max_mib=35))
    if requests["cold_start"]["latency_samples_ms"]:
        boundary("boundary_cold", "cli_cold_p99_lt_15ms", lambda r: latency_limit(r["requests"]["cold_start"], 15.))
    reject("checkpoint", "single_complete_round", lambda r: r.update(complete=False))
    reject("false_self_test", "self_test", lambda r: r.update(self_test_passed=False))
    reject("false_acceptance", "acceptance_passed", lambda r: r["acceptance"].update(passed=False))
    reject("false_flag", "eligible", lambda r: r["acceptance"].update(eligible=False, passed=True))
    reject("empty_thresholds", "gate_set", lambda r: r["acceptance"].update(threshold_checks={}))
    if PROCESS_CHECKS:
        def short_warmup(row):
            # Keep both ledgers internally consistent and the formal count at 6,000.
            n = FROZEN["warmup"] * FROZEN["short_rate"] - 1
            resources = row["resources"]
            resources["cli_warmup_children"].update(invocations=n, accounted_invocations=n,
                                                     successful_invocations=n, failed_invocations=0)
            resources["cli_warmup_collector"]["invocations"] = n

        reject("wrong_cli_scope", "integrity",
               lambda r: r["resources"]["cli_children"].update(scope=CLI_COLLECTOR_SCOPE))
        reject("wrong_collector_scope", "integrity",
               lambda r: r["resources"]["cli_collector"].update(scope=CLI_CHILD_SCOPE))
        reject("missing_cold_coverage", "integrity",
               lambda r: r["resources"]["cli_cold_children"].pop("coverage", None))
        reject("missing_warmup_collector", "integrity", lambda r: r["resources"].pop("cli_warmup_collector", None))
        if warmup_accounted(report["resources"]):
            reject("short_warmup", "integrity", short_warmup)
        reject("missing_process_check", "gate_set", lambda r: r["acceptance"]["checks"].pop(PROCESS_CHECKS[0]))
        reject("non_boolean_process_check", "resource_samples",
               lambda r: r["acceptance"]["checks"].update(process_accounting_complete=1))
        reject("invalid_clock", "resource_samples", lambda r: r["resources"]["daemon_tree_clock"].update(before=None))
        window = number(report["resources"]["daemon_tree_clock"].get("window_seconds"))
        if window is not None:
            reject("clock_shorter_than_load", "resource_samples", lambda r: r.update(elapsed_seconds=window + 1))
            reject("clock_longer_than_run", "resource_samples",
                   lambda r: r["lifecycle"].update(total_wall_seconds=window - 1))

            def overlaps_warmup(row):
                from benchlib.tree_clock import clock_report
                # Recompute a consistent counter that fits the full run but includes warmup.
                clock = row["resources"]["daemon_tree_clock"]
                start = clock["before"]
                span = row["lifecycle"]["total_wall_seconds"] - FROZEN["warmup"]
                end = dict(clock["after"], wall_ns=start["wall_ns"] + int(span * 1e9))
                row["resources"]["daemon_tree_clock"] = clock_report(start, end)

            reject("clock_overlaps_warmup", "resource_samples", overlaps_warmup)
        reject("clock_issue", "resource_samples",
               lambda r: r["resources"]["daemon_tree_clock"].update(issues=["tree_clock_inconsistent"]))
        reject("incomplete_daemon_sample", "resource_samples",
               lambda r: r["resources"]["daemon_load"].update(complete=False))
        reject("inconsistent_tree", "resource_samples",
               lambda r: r["resources"]["daemon_tree"].update(issues={"incomplete_snapshot": 1}))
        reject("missing_provider_sample", "resource_samples",
               lambda r: r["resources"]["provider_load"].update(missing_samples=1))
        reject("missing_provider_rss", "resource_samples",
               lambda r: r["resources"]["provider_load"].pop("rss_max_mib", None))
        reject("wrong_provider_scope", "resource_samples",
               lambda r: r["resources"]["provider_load"].update(scope="provider_pid_set_unavailable"))
        reject("missing_cli_invocation", "resource_samples",
               lambda r: r["resources"]["cli_children"].update(accounted_invocations=5999))
        reject("cli_kernel_mismatch", "resource_samples",
               lambda r: r["resources"]["cli_children"].update(kernel_usage_matches=False))
        reject("missing_collector_sample", "resource_samples",
               lambda r: r["resources"]["cli_collector"].update(invocations=5999))
        reject("collector_error", "resource_samples",
               lambda r: r["resources"]["cli_collector"].update(issues=["collector_error"]))
        reject("missing_kernel_summary", "resource_samples", lambda r: r["resources"].pop("kernel_load", None))
        reject("missing_system_time", "resource_samples",
               lambda r: r["resources"]["provider_load"].update(system_cpu_seconds=None))
        reject("wrong_system_time", "resource_samples",
               lambda r: r["resources"]["kernel_load"].update(
                   system_seconds=(r["resources"]["kernel_load"].get("system_seconds") or 0) + 1.0))
        reject("missing_cold_invocation", "resource_samples",
               lambda r: r["resources"]["cli_cold_children"].update(accounted_invocations=19))
        reject("cold_timeout", "resource_samples",
               lambda r: r["resources"]["cli_cold_children"].update(timed_out_invocations=1))
    if TIMEOUT_PHASES:
        reject("hidden_timeout", "request_samples", lambda r: r["requests"]["cli"].update(
            timeout_phases={**dict.fromkeys(TIMEOUT_PHASES, 0), "before_dispatch": 1}))
    reject("stale", "fresh_timestamps", expire_round)
    reject("stale_start", "fresh_timestamps", lambda r: r.update(started_unix_ns=time.time_ns() - MAX_AGE_NS - 1))
    reject("nan", None, lambda r: r.update(elapsed_seconds=float("nan")))
    reject("infinity", None, lambda r: r["resources"]["daemon_load"].update(rss_max_mib=float("inf")))
    reject("missing_live_digest", "owned_exe", lambda r: r["observation"].pop("live_binary_sha256", None))
    other_digest = "0" * 64 if report.get("package_binary_sha256") != "0" * 64 else "1" * 64
    reject("wrong_live_digest", "owned_exe", lambda r: r["observation"].update(live_binary_sha256=other_digest))
    reject("orphan", "cleanup", lambda r: r["observation"].update(no_orphans=False))
    for state in ("exited", "running"):
        reject(f"hidden_{state}_orphan", "cleanup", lambda r: r["observation"].update(
            no_orphans=True, orphan_counts={"exited": 0, "running": 0, state: 1}))
    reject("daemon_not_reaped", "cleanup", lambda r: r["lifecycle"].update(owned_daemon_reaped=False))
    reject("temp_not_removed", "cleanup", lambda r: r["lifecycle"].update(temporary_root_removed=False))
    reject("fake_green", "reported_counts_match", lambda r: r.update(total=0, passed=0))
    return rejected


def request_metrics(bucket):
    bucket = mapping(bucket)
    latency, service = bucket.get("latency_samples_ms"), bucket.get("service_samples_ms")
    return {**{key: bucket[key] if count(bucket.get(key)) else None for key in COUNTERS},
            **({"timeout_phases": numeric_fields(bucket.get("timeout_phases"), TIMEOUT_PHASES)} if TIMEOUT_PHASES else {}),
            "samples": len(latency) if isinstance(latency, list) else None,
            "service_samples": len(service) if isinstance(service, list) else None,
            "p99_ms": number(mapping(bucket.get("latency")).get("p99_ms"))}


def numeric_fields(source, keys):
    source = mapping(source)
    return {k: source[k] if count(source.get(k)) else None for k in keys}


def stream_metrics(report):
    streams = mapping(report.get("streams"))
    diag = mapping(report.get("stream_diagnostics"))
    target = mapping(report.get("benchmark_target"))
    failures = target.get("provider_source_failures")
    health = target.get("provider_sources_healthy")
    whole = mapping(diag.get("whole_run")).get("events")
    measured = mapping(streams.get("by_connection"))
    sources = mapping(diag.get("by_agent"))
    healthy = [mapping(mapping(agent).get("source")).get("healthy") for agent in sources.values()]
    # Keep the periodic source monitor distinct from the final peer snapshot.
    agents = {str(i) for i in range(FROZEN["agents"])}
    connections = {str(i) for i in range(FROZEN["connections"])}
    minimum = int(FROZEN["duration"] * FROZEN["stream_hz"] * .9)
    counts_known = measured.keys() == connections and all(count(n) for n in measured.values())
    health_known = sources.keys() == agents and all(type(v) is bool for v in healthy)
    return {
        "whole_run_events": whole if count(whole) else None,
        "subscriptions_meeting_minimum": sum(n >= minimum for n in measured.values()) if counts_known else None,
        "provider_sources_healthy": health if type(health) is bool else None,
        "sources_with_monitor_failures": (len(failures) if isinstance(failures, dict)
                                          and failures.keys() <= agents else None),
        "healthy_sources_at_end": sum(healthy) if health_known else None,
    }


def metrics(report):
    req = mapping(report.get("requests"))
    operations = {f"{kind}.{op}" for kind in ("persistent", "cli") for op in OPERATIONS}
    by_operation = {k: request_metrics(v) for k, v in req.items() if k in operations}
    resources = report.get("resources", {})
    obs = report.get("observation", {})
    streams = report.get("streams", {})
    acceptance = mapping(report.get("acceptance"))
    thresholds = mapping(acceptance.get("threshold_checks"))
    roles = mapping(report.get("benchmark_target")).get("release_artifacts_sha256")
    binary = report.get("package_binary_sha256")
    live = obs.get("live_binary_sha256")

    def flag(value):
        return value if type(value) is bool else None

    accounting = {}
    if PROCESS_CHECKS:
        accounting["process_checks"] = {k: flag(mapping(acceptance.get("checks")).get(k)) for k in PROCESS_CHECKS}
        kernel = mapping(resources.get("kernel_load"))
        accounting["warmup_accounted"] = warmup_accounted(resources)
        accounting["cli_scopes_match"] = cli_scopes_match(resources)
        for name in ("cli_collector", "cli_warmup_collector"):
            collector = mapping(resources.get(name))
            accounting[name] = {"complete": flag(collector.get("complete")),
                                **numeric_fields(collector, ("invocations",))}
        accounting["kernel_load"] = {
            "complete": flag(kernel.get("complete")), "system_seconds": number(kernel.get("system_seconds")),
            "system_seconds_by_scope": {key: number(mapping(resources.get(key)).get(field))
                                        for key, field in SYSTEM_TIME_FIELDS.items()},
        }
        for name in ("daemon_tree_clock", "daemon_tree", "provider_load"):
            scope = mapping(resources.get(name))
            accounting[name] = {"complete": flag(scope.get("complete")),
                                **numeric_fields(scope, ("samples", "missing_samples"))}
        accounting["daemon_tree_clock"]["window_seconds"] = number(mapping(resources.get("daemon_tree_clock")).get("window_seconds"))
        for name in (*CLI_SCOPES, "cli_warmup_children"):
            failures = CLI_SCOPES[name][1] if name in CLI_SCOPES else CLI_FAILURES
            scope = mapping(resources.get(name))
            accounting[name] = {**numeric_fields(scope, CLI_TOTALS + failures),
                                **{k: flag(scope.get(k)) for k in ("complete", "workload_successful", "kernel_usage_matches")}}
    return {
        **accounting,
        "benchmark_exit_code": report.get("benchmark_exit_code"),
        "rust_release": report.get("backend") == "rust" and report.get("measurement_kind") == "paseo_release_benchmark",
        "roles_match_package": bool(binary) and roles == {"paseo-daemon": binary, BINARY: binary},
        "self_test_passed": flag(report.get("self_test_passed")),
        "eligible": flag(acceptance.get("eligible")), "passed": flag(acceptance.get("passed")),
        "threshold_checks": {k: flag(thresholds.get(k)) for k in THRESHOLDS},
        "elapsed_seconds": report.get("elapsed_seconds"), "lifecycle": report.get("lifecycle"),
        "observed_exe": obs.get("owned_exe_verified"), "no_orphans": obs.get("no_orphans"),
        "live_binary_sha256": live if matches("[0-9a-f]{64}", live) else None,
        "orphan_counts": obs.get("orphan_counts"),
        "requests": {k: request_metrics(req[k]) for k in ("persistent", "cli", "cold_start") if k in req},
        "by_operation": by_operation,
        "ws_p99_ms": {op: by_operation.get(f"persistent.{op}", {}).get("p99_ms") for op in OPERATIONS},
        "ws_timings": ws_timings(req),
        **stream_metrics(report),
        "peer_progress": peer_progress(report),
        "stream_details": stream_details(report),
        "stream_events": streams.get("events"), "subscriptions": len(streams.get("by_connection", {})),
        "active_agents": len(streams.get("by_agent", {})),
        "min_events": min(streams.get("by_connection", {}).values(), default=None),
        "stream_errors": {k: streams.get(k) for k in ("gaps", "duplicates", "out_of_order", "invalid", "errors")},
        "idle_max_mib": resources.get("daemon_idle", {}).get("rss_max_mib"),
        "load_max_mib": resources.get("daemon_load", {}).get("rss_max_mib"),
        "rss_trend": rss_trend(obs.get("rss_since_stream_epoch")),
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--candidate-dir", type=Path, help="downloaded archives and preflight-{arch}.json for both targets")
    parser.add_argument("--inspect-candidate", action="store_true", help="check the pair offline without executing it")
    parser.add_argument("--candidate-sha", help="locally available source commit to inspect instead of HEAD")
    parser.add_argument("--evidence-dir", type=Path, metavar="NEW_DIR", help="retain the original local report and audit")
    parser.add_argument("--exclude-binary-sha256", help="reject a previously measured executable before starting load")
    args = parser.parse_args(argv)
    if args.inspect_candidate and (args.candidate_dir is None or args.evidence_dir is not None):
        parser.error("--inspect-candidate requires --candidate-dir and cannot retain run evidence")
    if args.candidate_sha is not None and (not args.inspect_candidate or
                                           not matches("[a-f0-9]{40}", args.candidate_sha)):
        parser.error("--candidate-sha requires --inspect-candidate and a full lowercase Git commit SHA")
    if args.exclude_binary_sha256 is not None and not re.fullmatch("[a-f0-9]{64}", args.exclude_binary_sha256):
        parser.error("expected a lowercase SHA-256 digest")
    summary = {"suite": "load", "result": "failed", "python": platform.python_version()}
    stage = "candidate_pair" if args.candidate_dir is not None else "build"
    try:
        target, _ = native_target()
        commit = args.candidate_sha or git("rev-parse", "HEAD")
        summary.update(target=target, sha=commit)
        if args.candidate_sha is not None:
            try:
                resolved = git("rev-parse", "--verify", f"{commit}^{{commit}}")
            except subprocess.CalledProcessError as error:
                raise ValueError("candidate_source_missing") from error
            if resolved != commit:
                raise ValueError("candidate_source_missing")
        with tempfile.TemporaryDirectory(prefix="rp13e-verify-", dir="/tmp") as directory, verification_guard():
            root = Path(directory)
            if args.candidate_dir is None:
                archive, binary_sha = build_package(root, commit, target)
                archive_sha = sha256(archive)
            else:
                archive, pair = candidate_pair(args.candidate_dir, root, commit, target, args.exclude_binary_sha256)
                summary["candidate"] = pair
                binary_sha = pair["packages"][target]["binary_sha256"]
                archive_sha = pair["packages"][target]["archive_sha256"]
                reject_unchanged_sources(commit, TARGETS)
            summary.update(archive_sha256=archive_sha, package_binary_sha256=binary_sha)
            if not args.inspect_candidate:
                stage = "evidence_directory"
                output_dir = reserve_evidence_dir(args.evidence_dir) if args.evidence_dir is not None else root
                stage = "offline_controls"
                controls = real_controls(root, archive, commit, target, exclude_binary_sha256=args.exclude_binary_sha256)
                summary["version"] = controls.pop("version")
                summary["offline_controls"] = controls
                stage = "formal_round"
                if sha256(archive) != archive_sha:
                    raise ValueError("release_snapshot_changed")
                output = output_dir / "report.json"
                report, code = run_qualification_cli(archive, commit, target, output, home=root)
                summary["report_sha256"] = sha256(output)
                stage = "audit"
                audit = validate_report(report, expected_sha=commit, expected_target=target,
                                        expected_archive=archive_sha, expected_binary=binary_sha)
                if args.evidence_dir is not None:
                    atomic_json(output_dir / "audit.json", audit)
                    summary["audit_sha256"] = sha256(output_dir / "audit.json")
                summary.update(qualification={k: report[k] for k in SUMMARY_KEYS}, exit_code=code,
                               complete=report.get("complete"), independent_audit_ok=audit["ok"],
                               failed_checks=[k for k, v in audit["checks"].items() if v is not True],
                               benchmark=metrics(report))
                if report.get("error"):
                    summary.update(error=report["error"], failed_stage=report.get("failed_stage"))
                if report.get("complete") is True:
                    stage = "negative_controls"
                    summary["negative_controls_rejected"] = negative_controls(report)
        # Don't claim success until the outer guard and temporary root are clean.
        if args.inspect_candidate:
            summary["result"] = "inspected"
        elif report.get("complete") is True and code == 0 and audit["ok"] and report["ok"] is True:
            summary["result"] = "passed"
    except KeyboardInterrupt:
        summary.update(failed_stage=stage, error="interrupted")
    except (ValueError, OSError, RuntimeError, KeyError, TypeError, IndexError, subprocess.SubprocessError) as e:
        summary.update(failed_stage=stage, error=type(e).__name__)
        if isinstance(e, FixtureFailure):
            summary["control_diagnostics"] = e.details
        if isinstance(e, DescendantError):
            summary["verification_orphan_counts"] = e.counts
        if isinstance(e, (ValueError, RuntimeError)) and str(e) in {
                "verification_orphans", "unreaped_descendants", "subreaper_unavailable",
                "invalid_candidate_identity", "candidate_pair_mismatch", "withdrawn_candidate", "candidate_source_missing",
                "invalid_candidate_archive", "unchanged_failed_sources", "invalid_evidence_directory",
                "previously_measured_binary", "invalid_local_evidence", "queued_artifact_missing", "invalid_package_input",
                "dirty_release_sources", "queued_cargo_unavailable", "queued_build_failed", "release_snapshot_changed",
                "native_release_version_failed", "qualification_summary_invalid", "qualification_window_invalid",
                "negative_control_accepted",
                "wrong_package_accepted", "quick_fixture_negative_failed", "stream_gap_negative_failed",
                "response_negative_failed"}:
            summary["error"] = str(e)
    print(json.dumps(summary, indent=2, allow_nan=False))
    return 0 if summary["result"] in {"inspected", "passed"} else 1


if __name__ == "__main__":
    raise SystemExit(main())
