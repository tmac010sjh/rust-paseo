"""Release admission over immutable downloaded bytes. No build or release API calls."""
from __future__ import annotations

from dataclasses import dataclass, replace
import hashlib
import importlib
import json
import math
import os
from pathlib import Path
import platform
import re
import subprocess
import sys
import tarfile
import tempfile
import time

ROOT = Path(__file__).resolve().parents[3]
WORKFLOW = ".github/workflows/candidate-release.yml"
STAGE_JOBS = {"check-build": "build", "build-digests": "build", "seal": "build",
              "preflight": "qualify", "check-report": "qualify",
              "admit": "admit", "recheck": "publish", "check-assets": "publish"}
ARCHES = {"x86_64": "ubuntu-24.04", "aarch64": "ubuntu-24.04-arm"}
SUITES = ("full", "smoke", "load")
# Independent expected plan for the archive mode of smoke/run.py, not the
# additional self-tests run by the development-only smoke/verify.py command.
SMOKE_CHECKS = (
    "identity", "archive_digest", "install_audit", "sdk_dependency", "official_sdk",
    "first_ready_status", "official_connection", "project_add_list", "offline_agent",
    "send_live_delta", "terminal_and_history", "cli_inspect_logs", "stop_running_turn",
    "first_shutdown", "same_home_restart", "restored_lists_history", "archive_and_lists",
    "final_shutdown", "driver_resources", "cleanup", "report",
)
# Reviewed load/checks.py checklist. This is NOT a request/sample count. A
# change of plan must be reviewed even when the runner's own audit agrees.
LOAD_CHECKS = frozenset({
    "schema", "identity", "fresh_timestamps", "native_linux", "benchmark_exit_zero", "single_complete_round",
    "real_release", "self_test", "eligible", "acceptance_passed", "gate_set", "owned_exe", "cleanup",
    "offline_pi", "rss_stable", "duration", "request_samples", "resource_samples", "stream_integrity",
    "integrity", "measured_thresholds", "check:no_request_failures", "check:all_connections_streaming",
    "check:streams_intact", "check:daemon_alive", "check:resource_samples_complete",
    "check:release_artifacts_unchanged", "check:first_events_valid", "check:whole_run_streams_intact",
    "check:provider_sources_healthy", "threshold:persistent_each_operation_p99_lt_50ms",
    "threshold:idle_rss_lt_35mib", "threshold:cli_cold_p99_lt_15ms",
})
LOAD_RECHECKS = LOAD_CHECKS | {
    "qualification_check_map", "reported_counts_match", "matches:sha", "matches:target",
    "matches:archive_sha256", "matches:package_binary_sha256",
}
# The local benchmark also supports older drivers. Their outer checklist
# has the same 33 names even when entire families of samples go unchecked.
LOAD_PROFILE = {
    "duration": 300, "warmup": 5, "idle_seconds": 2, "connections": 50, "short_rate": 20,
    "request_rate": 1, "agents": 10, "stream_hz": 20, "payload_bytes": 128, "timeout": 2,
    "max_inflight": 256, "cold_runs": 20,
}
LOAD_COUNTS = ("connections", "agents", "payload_bytes", "max_inflight", "cold_runs")
PROCESS_CHECKS = {"tree_clock_complete", "provider_samples_complete", "process_accounting_complete"}
TIMEOUT_PHASES = {"before_dispatch", "awaiting_result", "late_result"}
CLI_CHILD_SCOPE = "short_lived_cli_children_wait4_disjoint_subtrees"
CLI_EXIT_COVERAGE = "each_reaped_cli_exit_subtree"
CLI_COLLECTOR_SCOPE = "isolated_lifecycle_collector_processes"
LOAD_PEER = "scripts/fixtures/bench_pi_peer.py"
LOAD_MODULES = {
    "checks": "scripts/qualification/load/checks.py",
    "observe": "scripts/qualification/load/observe.py",
    "bench_audit_stream_integrity": "scripts/bench_audit_stream_integrity.py",
    "benchlib.load": "scripts/benchlib/load.py",
    "benchlib.model": "scripts/benchlib/model.py",
    "benchlib.release": "scripts/benchlib/release.py",
    "benchlib.tree_clock": "scripts/benchlib/tree_clock.py",
}
FIXED_PLANS = {"smoke": SMOKE_CHECKS, "load": LOAD_CHECKS}
OUTPUTS = {
    "build": [f"package-{arch}" for arch in ARCHES],
    "qualify": [f"checks-{arch}-{suite}" for arch in ARCHES for suite in SUITES],
    "admit": ["evidence"],
}
ARTIFACTS = OUTPUTS["build"] + OUTPUTS["qualify"]


class GateError(ValueError):
    pass


def require(ok, message: str) -> None:
    if not ok:
        raise GateError(message)


def checkout_sha() -> str:
    sha = subprocess.check_output(["git", "rev-parse", "--verify", "HEAD"], cwd=ROOT, text=True, timeout=15).strip()
    if os.getenv("GITHUB_ACTIONS") == "true":
        require(sha == os.getenv("GITHUB_SHA"), "checkout does not match GitHub SHA")
    return sha


def checkout_files(root: Path) -> set[str]:
    tracked = subprocess.check_output(["git", "ls-tree", "-rz", "--name-only", "HEAD"], cwd=root, timeout=60)
    return set(tracked.decode().split("\0")) - {""}


def pipeline():
    # Keep the checkout audit usable even if a release helper was omitted.
    sys.path.insert(0, str(ROOT / "scripts/release"))
    try:
        import pipeline as release
        return release
    finally:
        sys.path.pop(0)


def unique(pairs: list) -> dict:
    result = dict(pairs)
    require(len(result) == len(pairs), "duplicate JSON key")
    return result


def finite(token: str) -> float:
    value = float(token)
    require(math.isfinite(value), "non-finite number in JSON")
    return value


def read_snapshot(path: Path) -> tuple[dict, str]:
    require(path.is_file() and not path.is_symlink(), f"missing or unsafe {path.name}")
    data = path.read_bytes()
    obj = json.loads(data.decode("utf-8"), object_pairs_hook=unique, parse_float=finite, parse_constant=finite)
    require(isinstance(obj, dict), f"invalid {path.name}: expected JSON object")
    return obj, hashlib.sha256(data).hexdigest()


def read_record(path: Path) -> dict:
    return read_snapshot(path)[0]


def canonical(record: dict) -> str:
    return json.dumps(record, sort_keys=True, separators=(",", ":"), allow_nan=False)


def record_bytes(record: dict) -> bytes:
    return (canonical(record) + "\n").encode("utf-8")


def write_record(path: Path, record: dict) -> str:
    data = record_bytes(record)
    with path.open("xb") as stream:
        stream.write(data)
    return hashlib.sha256(data).hexdigest()


def exact_dir(directory: Path, names) -> None:
    require(directory.is_dir() and not directory.is_symlink(), f"missing or unsafe {directory.name}")
    require({p.name for p in directory.iterdir()} == set(names),
            f"missing or unexpected artifacts in {directory.name}")


def package(arch: str) -> str:
    return f"rust-paseo-linux-{arch}.tar.gz"


def file_digest(path: Path) -> str:
    # Download and final-file checks run before the checkout audit. Avoid
    # importing the release pipeline (and its deploy helper) just to hash.
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def require_ref_commit(root: Path, ref: str, sha: str) -> None:
    # --verify requires the exact ref. A revision lookup alone can fall back
    # to a branch named refs/tags/v... when the actual tag no longer exists.
    result = subprocess.run(["git", "show-ref", "--verify", "--dereference", "--", ref], cwd=root,
                            capture_output=True, text=True, timeout=15)
    rows = result.stdout.splitlines()
    require(result.returncode == 0 and rows, "missing or unverifiable release tag")
    # Annotated tags have a second, peeled row. HEAD is already the checked
    # out commit, so a tag pointing to a tree or blob cannot match it.
    expected = f"{sha} {ref}"
    require(rows == [expected] or (len(rows) == 2 and rows[-1] == expected + "^{}"),
            "release tag no longer points to the candidate commit")


@dataclass(frozen=True)
class Run:
    sha: str
    run_id: str
    run_attempt: str
    ref_name: str

    def __post_init__(self):
        require(re.fullmatch(r"[0-9a-f]{40}", self.sha), "invalid commit SHA")
        for value in (self.run_id, self.run_attempt):
            require(re.fullmatch(r"[1-9][0-9]*", value), "missing or local run identity")

    @classmethod
    def current(cls, stage: str) -> Run:
        require(os.getenv("GITHUB_ACTIONS") == "true", "official evidence requires GitHub Actions")
        run = cls(checkout_sha(), os.environ["GITHUB_RUN_ID"], os.environ["GITHUB_RUN_ATTEMPT"],
                  os.environ["GITHUB_REF_NAME"])
        run.check_source(stage, os.environ)
        if STAGE_JOBS[stage] == "publish" and os.environ["GITHUB_REF_TYPE"] == "tag":
            # Only publish has a full fetch. The event can predate a tag
            # deletion or move, especially when rerunning a previous attempt.
            require_ref_commit(ROOT, os.environ["GITHUB_REF"], run.sha)
        return run

    def check_source(self, stage: str, env) -> None:
        # GitHub expressions compare strings without regard to case. Check the
        # exact dispatch ref and the workflow that GitHub actually loaded too.
        require(env["GITHUB_EVENT_NAME"] in ("push", "workflow_dispatch"), "unexpected release event")
        if env["GITHUB_EVENT_NAME"] == "push":
            # A deletion push can carry the default branch's SHA. Only JSON
            # false proves an update or creation, even on a rerun.
            require(env.get("PUSH_DELETED") == "false", "deleted or unconfirmed push ref")
        kind, name, ref = env["GITHUB_REF_TYPE"], env["GITHUB_REF_NAME"], env["GITHUB_REF"]
        branch = kind == "branch" and name == "main" and ref == "refs/heads/main"
        tag = kind == "tag" and re.fullmatch(r"v[^/\s]*", name) and ref == f"refs/tags/{name}"
        require((branch or tag) and name == self.ref_name, "unexpected release ref")
        repo = env["GITHUB_REPOSITORY"]
        require(re.fullmatch(r"[^/\s]+/[^/\s]+", repo)
                and env["GITHUB_WORKFLOW_REF"] == f"{repo}/{WORKFLOW}@{ref}"
                and env["GITHUB_WORKFLOW_SHA"] == self.sha, "not the candidate workflow at this commit")
        require(env["GITHUB_JOB"] == STAGE_JOBS[stage], f"{stage}: unexpected release job")

    def identity(self, arch: str, archive: Path) -> dict:
        require(arch in ARCHES and archive.name == package(arch), "unexpected package target")
        require(archive.is_file() and not archive.is_symlink(), f"unsafe {arch} archive")
        return {"sha": self.sha, "run_id": self.run_id, "run_attempt": self.run_attempt,
                "target": f"{arch}-unknown-linux-gnu", "archive_sha256": file_digest(archive)}

    def check_build(self, archive: Path, target: str) -> None:
        # Match the candidate workflow and smoke installer on both architectures
        # without running the other platform's binary or extracting archive paths.
        expected = {
            "rust-paseo": None,  # The release pipeline separately audits the ELF.
            "BUILD.txt": f"Source commit: {self.sha}\nTarget: {target}\nRef: {self.ref_name}\n".encode(),
            "LICENSE": (ROOT / "LICENSE").read_bytes(),
            "NOTICE": (ROOT / "NOTICE").read_bytes(),
        }
        with tarfile.open(archive, "r|gz") as bundle:
            for member in bundle:
                require(member.name in expected, "unexpected or duplicate candidate member")
                data = expected.pop(member.name)
                require(member.type in (tarfile.REGTYPE, tarfile.AREGTYPE) and not member.issparse()
                        and member.mode == (0o755 if data is None else 0o644),
                        f"invalid candidate member type or mode for {member.name}")
                if data is not None:
                    require(member.size == len(data), f"invalid candidate {member.name}")
                    with bundle.extractfile(member) as stream:
                        require(stream.read() == data, f"invalid candidate {member.name}")
        require(not expected, "missing candidate members: " + ", ".join(sorted(expected)))


def report_counts(report: dict, suite: str, identity: dict) -> dict:
    """Bind even a failed summary to this run before showing its counters."""
    require(suite in SUITES and isinstance(report, dict), "invalid suite or report")
    for key, value in {**identity, "suite": suite}.items():
        actual = report.get(key)
        # load/run.py emits an integer attempt. All runners use a string ID.
        if key == "run_attempt" and type(actual) is int:
            actual = str(actual)
        require(actual == value, f"{suite}: report {key} mismatch")
    counts = {key: report.get(key) for key in ("total", "passed", "failed", "skipped")}
    require(all(type(n) is int and 0 <= n < 2**31 for n in counts.values())
            and counts["total"] == counts["passed"] + counts["failed"] + counts["skipped"],
            f"{suite}: invalid counts")
    return counts


def validate_report(report: dict, suite: str, identity: dict) -> dict:
    counts = report_counts(report, suite, identity)
    require(report.get("ok") is True and counts["total"] == counts["passed"] > 0
            and counts["failed"] == counts["skipped"] == 0,
            f"{suite}: empty, failed, skipped or incomplete results")
    # Also enforce fixed denominators when reading compact artifacts at both
    # boundaries. Matching a digest alone does not make a reduced plan valid.
    if suite in FIXED_PLANS:
        require(counts["total"] == len(FIXED_PLANS[suite]), f"{suite}: wrong qualification count")
    require("error" not in report and report.get("complete", True) is True
            and report.get("origin", "github") == "github", f"{suite}: error, incomplete or local report")
    return {**identity, "suite": suite, **counts, "ok": True}


def qualification_inputs(arch: str, suite: str, report: Path, pins: dict) -> tuple[Path, Path, dict]:
    temp = Path(os.environ["RUNNER_TEMP"]).resolve(strict=True)
    require(temp.is_dir() and not temp.is_relative_to(ROOT), "runner temp must be outside the checkout")
    folder = report.parent
    require(folder.parent == temp and folder.resolve(strict=True) == folder
            and folder.name.startswith("qualification.") and report.name == "report.json",
            "expected a private qualification report under runner temp")
    # The build output pins SHA, run, attempt, target and archive digest.
    receipt = {"build_sha256": pins[f"package-{arch}"], "suite": suite, "folder": folder.name}
    return temp / "candidate-input", folder / "preflight.json", receipt


def read_preflight(marker: Path, receipt: dict) -> tuple[dict | None, dict | None]:
    recorded, pin = read_snapshot(marker)
    plan = recorded.pop("plan", None) if receipt["suite"] == "full" else None
    clock = recorded.pop("clock", None) if receipt["suite"] == "load" else None
    require(recorded == receipt, "report does not match native preflight")
    require(pin == os.getenv("GATE_PREFLIGHT_SHA256"), "missing or changed native preflight digest")
    return plan, clock


def check_package(directory: Path, arch: str, run: Run, pins: dict) -> tuple[dict, dict]:
    from full_plan import check_target_pins
    exact_dir(directory, [package(arch), "build.json"])
    identity = run.identity(arch, directory / package(arch))
    receipt, digest = read_snapshot(directory / "build.json")
    targets = receipt.pop("target_sha256", None)
    require(receipt == identity, f"{arch}: wrong build receipt or changed bytes")
    require(digest == pins[f"package-{arch}"], f"{arch}: receipt differs from build output")
    run.check_build(directory / package(arch), identity["target"])
    check_target_pins(targets)
    return identity, targets


def inspect_archive(archive: Path, arch: str, identity: dict) -> dict:
    return pipeline().validate_artifact({"source_commit": identity["sha"]}, {
        "target": arch, "triple": identity["target"], "path": archive,
        "sha256": identity["archive_sha256"],
    })


def require_native(arch: str) -> None:
    require(platform.system() == "Linux" and platform.machine() == arch, "non-native package runner")


def build_record(directory: Path, arch: str, run: Run, metadata: Path) -> dict:
    """Derive the expected record directly from this job's package and Cargo metadata."""
    from full_plan import target_pins
    require_native(arch)
    archive = directory / package(arch)
    exact_dir(directory, [archive.name])
    identity = run.identity(arch, archive)
    identity["target_sha256"] = target_pins(ROOT, metadata)
    return identity


def seal_native(directory: Path, arch: str, run: Run, metadata: Path, expected_sha256: str) -> str:
    archive = directory / package(arch)
    identity = build_record(directory, arch, run, metadata)
    inspect_archive(archive, arch, identity)
    run.check_build(archive, identity["target"])
    require(hashlib.sha256(record_bytes(identity)).hexdigest() == expected_sha256,
            f"{arch}: build record changed before sealing")
    print(f"{arch}: sealed archive {identity['archive_sha256']}")
    return write_record(directory / "build.json", identity)


def inspect_native(directory: Path, arch: str, run: Run, pins: dict) -> dict:
    require_native(arch)
    archive = directory / package(arch)
    identity, targets = check_package(directory, arch, run, pins)
    inspect_archive(archive, arch, identity)
    with tempfile.TemporaryDirectory() as home, tarfile.open(archive, "r:gz") as bundle:
        binary = Path(home) / "rust-paseo"
        with bundle.extractfile(binary.name) as source:
            binary.write_bytes(source.read())
        binary.chmod(0o700)
        for option, marker in (("--version", b"rust-paseo "), ("--help", b"Usage:")):
            output = subprocess.check_output([binary, option], cwd=home, timeout=20,
                                             env={"HOME": home, "PASEO_HOME": home, "PATH": os.defpath})
            require(marker in output, f"packaged CLI failed {option}")
    print(f"{arch}: verified archive {identity['archive_sha256']}")
    return targets


def load_clock() -> dict[str, int]:
    # Both reads happen on the same native runner, outside the suite process.
    return {"unix_ns": time.time_ns(), "monotonic_ns": time.monotonic_ns()}


def check_load_window(report: dict, start: dict | None, end: dict) -> None:
    # An otherwise fresh benchmark may predate this invocation. Compare E's
    # timestamps with the gate's wall clock and measure elapsed time separately.
    require(isinstance(start, dict) and start.keys() == end.keys() == {"unix_ns", "monotonic_ns"},
            "load: missing preflight clock")
    first, last = report.get("started_unix_ns"), report.get("finished_unix_ns")
    require(all(type(value) is int and value > 0 for value in (*start.values(), *end.values(), first, last)),
            "load: invalid timing evidence")
    require(start["unix_ns"] <= first < last <= end["unix_ns"], "load: report outside this invocation")
    minimum = sum(LOAD_PROFILE[key] for key in ("idle_seconds", "warmup", "duration"))
    available = min(last - first, end["monotonic_ns"] - start["monotonic_ns"])
    require(available >= minimum * 10**9,
            "load: insufficient time for idle, warmup and formal measurement")
    observation = report.get("observation")
    driver = observation.get("driver_wall_seconds") if isinstance(observation, dict) else None
    require(type(driver) in (int, float) and minimum <= driver <= available / 10**9,
            "load: driver duration inconsistent with this invocation")


def check_load_profile(profile, source: str) -> None:
    # JSON equality alone accepts both 50.0 connections and a true request rate.
    require(isinstance(profile, dict) and profile == LOAD_PROFILE
            and all(type(value) in (int, float) for value in profile.values())
            and all(type(profile[key]) is int for key in LOAD_COUNTS),
            f"load: unexpected {source} workload")


def check_load_contract(profile, process_checks, timeout_phases) -> None:
    check_load_profile(profile, "frozen")
    for label, actual, expected in (("process checks", process_checks, PROCESS_CHECKS),
                                    ("timeout phases", timeout_phases, TIMEOUT_PHASES)):
        require(isinstance(actual, (tuple, list)) and len(actual) == len(expected) and set(actual) == expected,
                f"load: missing or unexpected {label}")


def check_request_audit(validate, model) -> None:
    """Exercise the actual report path. Older auditors expose the same check names."""
    require(tuple(model.OPERATIONS) == ("logs", "inspect", "project_ls", "workspace_ls"),
            "load: unexpected benchmark operations")
    duration = LOAD_PROFILE["duration"]

    def bucket(values, *, cold=False, dispatch_gap=True):
        stats = model.RequestStats(offered=len(values))
        for ms in values:
            stats.success(0, ms / 2000 if dispatch_gap else 0, ms / 1000)
        return stats.report(0 if cold else duration)

    def samples(fault=None):
        requests = {"cold_start": bucket([1, 2], cold=True, dispatch_gap=fault == "cold_start")}
        for kind in ("persistent", "cli"):
            requests[kind] = bucket([1, 2, 3, 4, 5])
            requests[f"{kind}.logs"] = bucket([3, 1] if fault == kind else [1, 3])
            for op, ms in (("inspect", 2), ("project_ls", 4), ("workspace_ls", 5)):
                requests[f"{kind}.{op}"] = bucket([ms])
        if fault and fault.startswith("zero_"):
            # Keep summary percentiles positive and both completion lists
            # consistent. Only inspection of individual samples detects this.
            kind = fault.removeprefix("zero_")
            requests[kind]["service_samples_ms"][0] = 0.0
            if kind == "cold_start":
                requests[kind]["latency_samples_ms"][0] = 0.0
            else:
                requests[f"{kind}.logs"]["service_samples_ms"][0] = 0.0
        return requests

    def control(requests, label, expected):
        # These incomplete rows have no run, archive or qualification identity.
        audit = validate(dict(requests=requests, elapsed_seconds=duration, package_binary_sha256="0" * 64))
        require(isinstance(audit, dict) and audit.get("ok") is False and isinstance(audit.get("checks"), dict)
                and audit["checks"].get("request_samples") is expected,
                f"load: request sample audit failed control {label}")

    for fault in (None, "persistent", "cli", "cold_start", "zero_persistent", "zero_cli", "zero_cold_start"):
        control(samples(fault), fault or "ordered", fault is None)

    # logs=[1,2] and inspect=[1,3] both need a distinct 1 before their
    # second completion. Separate subsequence and count checks miss reuse
    # of the first 1 when the other 1 is last. Either operation can lead.
    for kind in ("persistent", "cli"):
        for label, order, valid in (("logs_first", [1, 2, 1, 3], True),
                                    ("inspect_first", [1, 3, 1, 2], True),
                                    ("logs_conflict", [1, 2, 3, 1], False),
                                    ("inspect_conflict", [1, 3, 2, 1], False)):
            requests = samples()
            requests[kind] = bucket([*order, 4, 5])
            requests[f"{kind}.logs"] = bucket([1, 2])
            requests[f"{kind}.inspect"] = bucket([1, 3])
            control(requests, f"tied_{kind}_{label}", valid)


def timing_control(wall: float) -> dict:
    # No run or package identity. Startup, shutdown, idle and 20 sequential
    # cold starts consume 8.25 s. The latest subscriber then waits 0.5 s.
    readers = {str(i): {"first_event_after_ms": 100} for i in range(LOAD_PROFILE["connections"])}
    readers["7"]["first_event_after_ms"] = 500
    return dict(started_unix_ns=1, finished_unix_ns=316 * 10**9, elapsed_seconds=300,
                lifecycle=dict(startup_seconds=5, shutdown_seconds=1, total_wall_seconds=wall),
                requests={"persistent": {"latency": {"p99_ms": 1}}, "cold_start": {"latency_samples_ms": [12.5] * 20}},
                resources={"daemon_idle": {}}, observation=dict(driver_wall_seconds=314,
                                                               rss_since_stream_epoch=[[0, 25], [305, 25]]),
                stream_diagnostics=dict(by_subscription=readers), package_binary_sha256="0" * 64)


def check_duration_audit(validate) -> None:
    """The last first-event wait precedes warmup. It cannot overlap the measured load."""
    for fault in (None, "late", "untimed", "missing"):
        row = timing_control(313.75)
        readers = row["stream_diagnostics"]["by_subscription"]
        if fault == "late":
            readers["7"]["first_event_after_ms"] += 1
        if fault == "untimed":
            del readers["7"]["first_event_after_ms"]
        if fault == "missing":
            del readers["8"]
        audit = validate(row)
        require(isinstance(audit, dict) and audit.get("ok") is False and isinstance(audit.get("checks"), dict)
                and audit["checks"].get("duration") is (fault is None),
                f"load: first-event duration audit failed control {fault or 'boundary'}")


def check_resource_audit(validate, clock_report, kernel_resource_scope) -> None:
    """Check the process clock and provider samples through E's actual report auditor."""
    def snapshot(ns):
        return dict.fromkeys(("task_clock_ns", "enabled_ns", "running_ns", "wall_ns"), ns)

    def cli(n):
        return dict(complete=True, workload_successful=True, kernel_usage_matches=True, issues=[],
                    invocations=n, accounted_invocations=n, successful_invocations=n, failed_invocations=0,
                    timed_out_invocations=0, cancelled_invocations=0, collection_errors=0, system_seconds=1.0)

    # A 300 s workload and up to 250 ms of drain fit after first events and
    # warmup. Recompute the counter report even for a one-nanosecond overrun.
    for fault in (None, "overlap", "short", "scope", "rss", "cpu"):
        row = timing_control(314)
        ns = {"overlap": 300_250_000_001, "short": 299_999_999_999}.get(fault, 300_250_000_000)
        clock = clock_report(snapshot(10**9), snapshot(10**9 + ns))
        stats = dict(complete=True, samples=3, missing_samples=0, rss_mean_mib=10, rss_max_mib=12,
                     vmhwm_mib=13, cpu_mean_pct=4, cpu_peak_pct=10, system_cpu_seconds=1.0)
        provider = dict(stats, scope="owned_provider_pid_set")
        if fault == "scope":
            provider["scope"] = "daemon"
        if fault == "rss":
            del provider["rss_mean_mib"]
        if fault == "cpu":
            provider["cpu_peak_pct"] = False
        children, collector = cli(6000), cli(6000)
        children["cancelled_during_acquire"] = 0
        scopes = [stats, provider, stats, children, collector]
        row["resources"] = dict(daemon_idle=stats, daemon_load=stats, driver_load=stats, provider_load=provider,
                                daemon_tree=dict(stats, issues={}), daemon_tree_clock=clock, cli_cold_children=cli(20),
                                cli_children=children, cli_collector=collector,
                                kernel_load=kernel_resource_scope(scopes, row["elapsed_seconds"]))
        row["acceptance"] = {"checks": dict.fromkeys(PROCESS_CHECKS, True)}
        audit = validate(row)
        require(isinstance(audit, dict) and audit.get("ok") is False and isinstance(audit.get("checks"), dict)
                and audit["checks"].get("duration") is True
                and audit["checks"].get("resource_samples") is (fault is None),
                f"load: process accounting audit failed control {fault or 'boundary'}")


def cli_scope_control() -> dict:
    child = dict(scope=CLI_CHILD_SCOPE, coverage=CLI_EXIT_COVERAGE)
    return dict(cli_children=child, cli_cold_children=child.copy(), cli_collector=dict(scope=CLI_COLLECTOR_SCOPE))


def check_cli_scope_audit(matches) -> None:
    # The same request totals can describe either a collector invocation or an
    # actual child exit. Exercise E's distinction separately for each ledger.
    require(callable(matches) and matches(cli_scope_control()) is True, "load: CLI scope audit unavailable")
    for name, fields in cli_scope_control().items():
        for field in fields:
            wrong = CLI_CHILD_SCOPE if name == "cli_collector" else CLI_COLLECTOR_SCOPE
            for fault in ("missing", "mixed"):
                resources = cli_scope_control()
                if fault == "missing":
                    del resources[name][field]
                else:
                    resources[name][field] = wrong
                require(matches(resources) is False, f"load: CLI scope audit accepted {fault} {name}.{field}")


def warmup_control() -> dict:
    # The driver clears both counters before starting its measured window.
    n = LOAD_PROFILE["warmup"] * LOAD_PROFILE["short_rate"]
    children = dict(scope=CLI_CHILD_SCOPE, coverage=CLI_EXIT_COVERAGE,
                    invocations=n, accounted_invocations=n, successful_invocations=n, failed_invocations=0,
                    cancelled_invocations=0, timed_out_invocations=0, collection_errors=0, issues=[],
                    complete=True, kernel_usage_matches=True, workload_successful=True)
    collector = dict(scope=CLI_COLLECTOR_SCOPE, complete=True, invocations=n, issues=[])
    return dict(cli_warmup_children=children, cli_warmup_collector=collector)


def check_warmup_audit(accounted) -> None:
    require(callable(accounted), "load: warmup accounting unavailable")
    for case in ("complete", "recorded_timeout", "children", "collector", "short", "scope", "boolean", "error", "exits"):
        resources = warmup_control()
        children, collector = resources["cli_warmup_children"], resources["cli_warmup_collector"]
        n = children["invocations"] - 1
        if case == "recorded_timeout":
            children.update(successful_invocations=n, failed_invocations=1, timed_out_invocations=1,
                            workload_successful=False)
        elif case in ("children", "collector"):
            del resources["cli_warmup_" + case]
        elif case == "short":
            children.update(invocations=n, accounted_invocations=n, successful_invocations=n)
            collector["invocations"] = n
        elif case == "scope":
            collector["scope"] = children["scope"]
        elif case == "boolean":
            children["collection_errors"] = False
        elif case == "error":
            children["collection_errors"] = 1
        elif case == "exits":
            children["successful_invocations"] = n
        require(accounted(resources) is (case in ("complete", "recorded_timeout")),
                f"load: warmup accounting failed control {case}")


def load_validator(*, report: dict | None = None):
    # Wiring tests and the report signer also call this directly. Check the
    # load inputs before any module can execute, even on the first import.
    from sources import source_closure
    source_closure(suite="load")
    old_path = sys.path.copy()
    try:
        # Match load/run.py, including observe.py's sibling import of checks.
        sys.path[:0] = [str(ROOT / "scripts"), str(ROOT / "scripts/qualification/load")]
        for name, relative in LOAD_MODULES.items():
            module = importlib.import_module(name)
            require(Path(module.__file__).resolve() == ROOT / relative, f"load: non-checkout module {name}")
        checks = sys.modules["checks"]
        check_load_contract(checks.FROZEN, checks.PROCESS_CHECKS, checks.TIMEOUT_PHASES)
        model = sys.modules["benchlib.model"]
        # load/run.py sets --duration 300. All other parameters come from
        # the CLI's native defaults, independently of the auditor's FROZEN.
        driver = replace(model.BenchConfig(), duration=float(LOAD_PROFILE["duration"]))
        check_load_profile(driver.to_dict(), "driver")
        require(callable(getattr(sys.modules["observe"], "live_executable", None)),
                "load: live executable observer unavailable")
        # The earlier auditor used the same checklist but accepted sequence
        # numbers that a 20 Hz producer could not emit in the available time.
        require(callable(getattr(checks, "stream_budget", None))
                and callable(getattr(checks, "stream_schedule", None)),
                "load: stream schedule audit unavailable")
        # A final healthy snapshot cannot disclose a stall followed by recovery.
        observer = getattr(sys.modules["observe"], "PeerObserver", None)
        require(callable(observer) and callable(getattr(observer, "sample", None))
                and callable(getattr(checks, "peer_progress", None)),
                "load: continuous peer observation or audit unavailable")
        # The driver copies PEER and the auditor imports it by value. Both
        # could agree on an ignored local copy while the public file exists.
        require(all(getattr(module, "PEER", None) == ROOT / LOAD_PEER
                    for module in (sys.modules["benchlib.release"], checks)),
                "load: offline peer must come from the candidate checkout")
        require(callable(checks.validate_report) and callable(sys.modules["benchlib.tree_clock"].verified_clock)
                and callable(sys.modules["benchlib.tree_clock"].clock_report)
                and callable(sys.modules["benchlib.load"].kernel_resource_scope),
                "load: incomplete public benchmark validator")
        check_request_audit(checks.validate_report, model)
        check_duration_audit(checks.validate_report)
        check_resource_audit(checks.validate_report, sys.modules["benchlib.tree_clock"].clock_report,
                             sys.modules["benchlib.load"].kernel_resource_scope)
        check_warmup_audit(getattr(checks, "warmup_accounted", None))
        check_cli_scope_audit(getattr(checks, "cli_scopes_match", None))
        if report is not None:
            resources = report.get("resources")
            require(isinstance(resources, dict) and checks.warmup_accounted(resources) is True,
                    "load: missing or inconsistent warmup accounting")
            require(checks.cli_scopes_match(resources) is True, "load: missing or inconsistent CLI exit scopes")
        return checks.validate_report
    except SystemExit as error:
        raise GateError("load: public benchmark validator exited early") from error
    except (ImportError, AttributeError) as error:
        raise GateError("load: public benchmark validator unavailable") from error
    finally:
        sys.path[:] = old_path


def check_load_audit(audit) -> None:
    require(isinstance(audit, dict) and audit.get("ok") is True, "load: benchmark sample audit failed")
    checks = audit.get("checks")
    require(isinstance(checks, dict) and checks.keys() == LOAD_RECHECKS and all(v is True for v in checks.values()),
            "load: incomplete or failed sample rechecks")
    total = len(LOAD_RECHECKS)
    for key, expected in (("total", total), ("passed", total), ("failed", 0), ("skipped", 0)):
        require(type(audit.get(key)) is int and audit[key] == expected, "load: inconsistent sample recheck counts")


def validate_details(report: dict, suite: str, identity: dict, binary: str, *, full_plan: dict | None = None,
                     target_pins: dict | None = None) -> dict:
    for key in ("binary_sha256", "package_binary_sha256"):
        require(report.get(key, binary) == binary, f"{suite}: {key} differs from packaged executable")
    if suite == "full":
        from full_plan import compact_report
        return compact_report(report, full_plan, binary, target_pins)
    if suite == "smoke":
        require(report.get("source") == "archive" and report.get("sdk") == "0.21.0"
                and report.get("sandbox_removed") is True and report.get("binary_sha256") == binary,
                "smoke: missing archive, SDK or cleanup evidence")
        plan = [{"name": name, "status": "passed"} for name in SMOKE_CHECKS]
        require(report.get("checks") == plan, "smoke: incomplete or failed archive checks")
    elif suite == "load":
        require(report.get("origin") == "github" and report.get("complete") is True
                and report.get("package_binary_sha256") == binary, "load: missing native benchmark evidence")
        require(type(report.get("benchmark_exit_code")) is int and report["benchmark_exit_code"] == 0,
                "load: missing or failed benchmark exit status")
        observation = report.get("observation")
        require(isinstance(observation, dict) and observation.get("owned_exe_verified") is True
                and observation.get("live_binary_sha256") == binary and report.get("bytes_unchanged") is True,
                "load: running daemon not verified against packaged executable")
        target = report.get("benchmark_target")
        require(isinstance(target, dict) and target.get("release_artifacts_unchanged") is True
                and target.get("release_artifacts_sha256") == {"paseo-daemon": binary, "rust-paseo": binary},
                "load: benchmark roles differ from packaged executable")
        checks = report.get("qualification_checks")
        require(isinstance(checks, dict) and checks.keys() == LOAD_CHECKS and all(v is True for v in checks.values()),
                "load: incomplete or failed benchmark checklist")
        progress = observation.get("peer_progress")
        require(isinstance(progress, list) and progress, "load: missing peer progress samples")
        check_load_profile(report.get("config"), "report")
        require(target.get("peer_sha256") == file_digest(ROOT / LOAD_PEER),
                "load: offline peer digest differs from the candidate checkout")
        # Recompute thresholds and integrity from the raw samples before discarding
        # them. Do not import load/verify.py (local builds, not public qualification).
        audit_load = load_validator(report=report)
        audit = audit_load(report, expected_sha=identity["sha"], expected_target=identity["target"],
                           expected_archive=identity["archive_sha256"], expected_binary=binary)
        check_load_audit(audit)
    return {}


def fingerprint(name: str) -> str:
    require(isinstance(name, str) and name and name == name.strip(), "full: invalid identifier")
    return hashlib.sha256(name.encode()).hexdigest()


def full_ledger(plan, runs, total: int) -> dict[str, list[str]]:
    """Reconcile C's Observation records with a separately discovered plan."""
    expected = {}
    for shard, ids in plan.items():
        require(isinstance(ids, (tuple, list)), "full: invalid plan")
        expected[fingerprint(shard)] = sorted(fingerprint(case) for case in ids)
    check_full_ledger(expected, total)
    observed = {}
    for run in runs:
        key = fingerprint(run.shard)
        require(key in expected and key not in observed, "full: unexpected or duplicate shard")
        require(type(run.exit_code) is int and run.exit_code == 0, "full: shard process failed")
        passed = []
        for case, status in run.outcomes:
            require(status == "passed", "full: non-passing case")
            passed.append(fingerprint(case))
        require(type(run.executed) is int and run.executed == len(passed), "full: shard count mismatch")
        require(sorted(passed) == expected[key], "full: case IDs differ from plan")
        observed[key] = expected[key]
    require(observed.keys() == expected.keys(), "full: missing shard")
    return observed


def check_full_ledger(ledger, total: int) -> None:
    """Compact artifact contains only hashes of verified shard and case IDs."""
    require(isinstance(ledger, dict) and ledger, "full: missing verified shard ledger")
    seen = set()
    for shard, cases in ledger.items():
        require(isinstance(shard, str) and re.fullmatch(r"[a-f0-9]{64}", shard)
                and isinstance(cases, list) and cases, "full: invalid or empty shard")
        for case in cases:
            require(isinstance(case, str) and re.fullmatch(r"[a-f0-9]{64}", case) and case not in seen,
                    "full: invalid or duplicate case")
            seen.add(case)
        require(cases == sorted(cases), "full: unordered case digests")
    # One passing case cannot cover both product and non-product regressions.
    require(type(total) is int and len(seen) == total > 1, "full: incomplete case count")


def check_report_file(directory: Path, arch: str, run: Run, suite: str, raw: Path, out: Path, pins: dict,
                      *, load_window: tuple[dict | None, dict] | None = None, full_plan: dict | None = None) -> str:
    identity, targets = check_package(directory, arch, run, pins)
    report, digest = read_snapshot(raw)
    clean = validate_report(report, suite, identity)
    if suite == "load":
        require(load_window is not None, "load: missing invocation window")
        check_load_window(report, *load_window)
    details = inspect_archive(directory / package(arch), arch, identity)
    clean.update(validate_details(report, suite, identity, details["binary_sha256"], full_plan=full_plan,
                                  target_pins=targets))
    clean["report_sha256"] = digest
    pin = write_record(out, clean)
    print(f"{arch}/{suite}: {clean['passed']}/{clean['total']} passed")
    return pin


def output_name(key: str) -> str:
    return key.replace("-", "_")


def dependencies(needs: dict, *required: str) -> dict[str, str]:
    """Use the producer jobs' outputs as the independent record of what was uploaded."""
    require(isinstance(needs, dict) and set(needs) == set(required), "missing or unexpected job dependency")
    pins = {}
    for name, job in needs.items():
        require(isinstance(job, dict) and job.get("result") == "success", f"{name} did not succeed")
        outputs = job.get("outputs")
        require(isinstance(outputs, dict) and set(outputs) == {output_name(k) for k in OUTPUTS[name]},
                f"{name}: missing or unexpected job outputs")
        for key in OUTPUTS[name]:
            digest = outputs[output_name(key)]
            require(isinstance(digest, str) and re.fullmatch(r"[0-9a-f]{64}", digest) and digest not in pins.values(),
                    f"{name}: invalid or duplicate digest for {key}")
            pins[key] = digest
    return pins


def validate_downloads(root: Path, run: Run, needs: dict, *, publish: bool) -> tuple[dict, str]:
    """Read-only check of fresh downloads at both admission and publication."""
    pins = dependencies(needs, "build", "qualify", "admit") if publish else dependencies(needs, "build", "qualify")
    inputs = root / "inputs"
    exact_dir(inputs, ARTIFACTS)
    records = {}
    raw_reports = {}
    for arch in ARCHES:
        key = f"package-{arch}"
        identity, targets = check_package(inputs / key, arch, run, pins)
        records[key] = dict(identity, target_sha256=targets)
        for suite in SUITES:
            cell = f"checks-{arch}-{suite}"
            exact_dir(inputs / cell, ["evidence.json"])
            report, uploaded = read_snapshot(inputs / cell / "evidence.json")
            records[cell] = validate_report(report, suite, identity)
            if suite == "full":
                check_full_ledger(report.get("passed_by_shard"), records[cell]["total"])
                for field in ("passed_by_shard", "inventory_sha256", "native_shards", "empty_targets"):
                    require(field in report, "full: missing compact discovery evidence")
                    records[cell][field] = report[field]
                # check_downloaded_plans derives presence and value from the
                # reviewed ignore declarations and the current cell's target.
                if "manual_listing_sha256" in report:
                    records[cell]["manual_listing_sha256"] = report["manual_listing_sha256"]
            pin = report.get("report_sha256")
            require(isinstance(pin, str) and re.fullmatch(r"[0-9a-f]{64}", pin), f"{cell}: invalid raw report digest")
            records[cell]["report_sha256"] = pin
            require(report == records[cell], f"{cell}: unexpected fields in uploaded evidence")
            require(uploaded == pins[cell], f"{cell}: report differs from qualification output")
            # The original JSON binds both target and suite. A single raw
            # report cannot account for two independently successful cells.
            if pin in raw_reports:
                raise GateError(f"{cell}: reused raw report from {raw_reports[pin]}")
            raw_reports[pin] = cell
    digest = hashlib.sha256(canonical(records).encode()).hexdigest()
    if publish:
        require(digest == pins["evidence"], "downloaded evidence differs from admission")
    from full_plan import check_downloaded_plans
    check_downloaded_plans(root, records)
    return records, digest


def asset_digest(root: Path, records: dict, digest: str, *, generated: dict | None = None) -> str:
    """Bind the exact five files the publisher will read to this admission."""
    dist = root / "dist"
    metadata = ("release-manifest.json", "BUILD_REPORT.json")
    exact_dir(dist, [*(package(arch) for arch in ARCHES), *metadata, "SHA256SUMS"])
    hashes = {}
    for arch in sorted(ARCHES):
        path = dist / package(arch)
        source = root / "inputs" / f"package-{arch}" / path.name
        require(path.is_file() and not path.is_symlink()
                and source.resolve() == source.absolute() and path.samefile(source),
                f"{arch}: staged file is not the original download")
        hashes[path.name] = file_digest(path)
        require(hashes[path.name] == records[f"package-{arch}"]["archive_sha256"],
                f"{arch}: staged package changed")
    # sha256sum -c checks only the lines still present. Require both original
    # entries even if the checksum tool reported success.
    sums = dist / "SHA256SUMS"
    expected = "".join(f"{pin}  {name}\n" for name, pin in hashes.items()).encode("ascii")
    require(sums.is_file() and not sums.is_symlink() and sums.read_bytes() == expected,
            "incomplete or changed SHA256SUMS")
    hashes[sums.name] = hashlib.sha256(expected).hexdigest()
    for name in metadata:
        document, hashes[name] = read_snapshot(dist / name)
        if generated is not None:
            require(canonical(document) == canonical(generated[name]), f"{name} differs from verified data")
    return hashlib.sha256(canonical({"admission": digest, "assets": hashes}).encode()).hexdigest()


def stage_release(root: Path, run: Run, records: dict, digest: str) -> str:
    # Empty output directory only. Hard-link the original downloads; never extract,
    # repack, or take a manifest/checksum from a downloaded artifact.
    dist = root / "dist"
    dist.mkdir()
    inputs = root / "inputs"
    paths = {arch: dist / package(arch) for arch in ARCHES}
    for arch, path in paths.items():
        path.hardlink_to(inputs / f"package-{arch}" / path.name)
    manifest = dist / "release-manifest.json"
    release = pipeline()
    data = release.make_manifest(run.sha, paths, manifest)
    expected = {arch: records[f"package-{arch}"]["archive_sha256"] for arch in ARCHES}
    require({row["target"]: row["sha256"] for row in data["artifacts"]} == expected,
            "manifest does not match qualified bytes")
    tracking = release.build_tracking_report(manifest)
    tracking["qualification"] = {"evidence_sha256": digest, "records": records}
    release.write_report(dist / "BUILD_REPORT.json", tracking)
    with (dist / "SHA256SUMS").open("x", encoding="ascii") as sums:
        for arch in sorted(paths):
            sums.write(f"{expected[arch]}  {paths[arch].name}\n")
    assets = asset_digest(root, records, digest, generated={manifest.name: data, "BUILD_REPORT.json": tracking})
    print(f"Validated two packages and six reports; evidence sha256={digest}")
    return assets


def staged_evidence(root: Path) -> tuple[dict, str]:
    """Read the same unambiguous eight records at admission and publication."""
    report = root / "dist/BUILD_REPORT.json"
    require(not report.parent.is_symlink(), "unsafe release directory")
    qualification = read_record(report)["qualification"]
    records = qualification["records"]
    digest = qualification["evidence_sha256"]
    require(isinstance(records, dict) and records.keys() == set(ARTIFACTS)
            and hashlib.sha256(canonical(records).encode()).hexdigest() == digest,
            "invalid staged evidence")
    return records, digest


def admission_receipt(root: Path, needs: dict) -> str:
    pins = dependencies(needs, "build", "qualify")
    records, digest = staged_evidence(root)
    # Each producer signs its own file including the final LF. The aggregate
    # digest alone cannot detect a replacement of both report and receipt.
    for key, pin in pins.items():
        require(hashlib.sha256(record_bytes(records[key])).hexdigest() == pin,
                f"{key}: staged record differs from producer output")
    return f"evidence={digest}"


def staged_digest(root: Path, needs: dict) -> str:
    """Reopen the release files after the verifier exits, without importing checkout helpers."""
    admission = dependencies(needs, "build", "qualify", "admit")["evidence"]
    records, digest = staged_evidence(root)
    require(digest == admission, "staged evidence differs from admission")
    return asset_digest(root, records, admission)


if __name__ == "__main__":
    # The shell consumes exactly one line. Keep this read-only path independent
    # of verify.py, site packages, the release helper and the write credential.
    try:
        checks = {"--admission-receipt": admission_receipt, "--asset-digest": staged_digest}
        require(len(sys.argv) == 2 and sys.argv[1] in checks
                and Path.cwd() == ROOT and "GH_TOKEN" not in os.environ,
                "invalid staged verification invocation")
        needs = json.loads(os.environ["GATE_NEEDS"], object_pairs_hook=unique)
        print(checks[sys.argv[1]](ROOT, needs))
    except (OSError, ValueError, TypeError, KeyError, RuntimeError):
        sys.exit("Release blocked: could not confirm the staged assets")
