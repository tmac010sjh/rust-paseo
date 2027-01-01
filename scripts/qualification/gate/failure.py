"""Print a bounded failure summary. Never copy runner output or issue evidence."""
import argparse
import json
import os
from pathlib import Path
from statistics import median

from evidence import (ARCHES, LOAD_CHECKS, LOAD_PROFILE, PROCESS_CHECKS, SMOKE_CHECKS, SUITES, GateError, Run, check_package,
                      dependencies, qualification_inputs, read_preflight, read_record, report_counts, require_native, unique)


# The first uncompleted check may be unrelated to an error during cleanup.
# Only these literal runner codes are safe to include alongside the counts.
ARCHIVE_ERRORS = frozenset({
    "archive_unavailable", "archive_not_regular", "archive_size", "archive_changed", "archive_sha256_mismatch",
    "archive_deadline", "archive_audit_failed", "native_runner_required", "unsupported_target", "invalid_commit",
    "unsafe_member", "unsafe_member_mode", "member_stat", "resource_mismatch", "missing_member", "unpacked_digest",
})
PROCESS_ERRORS = frozenset({
    "process_deadline", "orphaned_descendant", "descendant_cleanup_timeout", "verifier_fd_leak",
    "unexpected_existing_child", "subreaper_unavailable", "subreaper_restore",
})
FULL_STAGES = ("checkout", "inventory", "catalog", "fixtures", "discovery", "executing")
FULL_FAMILIES = {"infrastructure", "discovery", "rust", "sdk", "product", "python", "node", "scenario"}
FULL_DISCOVERY_ERRORS = PROCESS_ERRORS | frozenset({
    "unreviewed_or_missing_path", "unreviewed_declarations", "unreviewed_rust_sources", "unreviewed_ignore",
    "unreviewed_scenario_matrix", "unreviewed_matrix_cases", "unreviewed_interop_checks", "missing_ignore_owner",
    "unclassified_python_tests", "unclassified_node_tests", "missing_native_registration", "missing_reviewed_test",
    "cargo_metadata_failed", "cargo_test_failed", "missing_cargo_target", "missing_doc_target",
    "missing_cargo_listing", "truncated_cargo_listing", "rust_list_failed", "rust_list_mismatch",
    "rust_ignore_list_failed", "rust_ignore_mismatch", "unknown_runtime_ignore", "cli_crash_fixture_drift",
})
ERROR_CODES = {
    "full": ARCHIVE_ERRORS | FULL_DISCOVERY_ERRORS | {
        "sha_mismatch", "dirty_tree", "invalid_actions_identity", "candidate_changed", "missing_shard", "run_incomplete",
        "missing_audit", "unexpected_audit", "invalid_audit",
        "historical_prd_drift", "history_unavailable", "catalog_export_failed", "missing_preview_fixture",
        "catalog_snapshot_rejected", "catalog_execution_failed", "catalog_unavailable",
        "missing_extensions", "missing_report", "tool_install_failed", "fixture_version",
        "unreviewed_extensions", "cargo_build_failed", "timeout",
        "missing_queue_fixture", "open_obligations", "product_audit_rejected", "node_version",
        "npm_ci_failed", "chromium_unavailable", "restart_projection_mismatch", "restart_setup_drift", "restart_record_drift",
        "restart_inputs_drift", "restart_metadata_drift", "missing_registration", "process_exit",
        "count_mismatch", "not_passed", "missing_id", "duplicate_id", "unexpected_id", "scenario_exit",
        "scenario_evidence_missing",
    },
    "smoke": ARCHIVE_ERRORS | PROCESS_ERRORS | {
        "npm_unavailable", "node_unavailable",
        "official_client_install_failed", "official_sdk_missing", "path_binary_used", "driver_exit",
        "driver_report_invalid", "ready_timeout", "sdk_connect_timeout", "step_timeout", "rpc_timeout",
        "shutdown_timeout", "pid_residue", "pid_file_left", "temp_residue", "cleanup_failed",
        "report_write_failed", "interrupted",
    },
    "load": frozenset({"identity_failed", "package_failed", "benchmark_failed", "recheck_failed",
                       "unreaped_descendants", "not_a_single_result"}),
}


def discovery_failure(error: Exception, runtime) -> str:
    # Preflight can fail before run.py has written any report. Only the
    # current checkout's runtime can issue a reviewed discovery reason.
    message = "full: independent discovery failed"
    if type(error) is getattr(runtime, "SmokeError", None) and len(error.args) == 1:
        code = error.args[0]
        if type(code) is str and code in FULL_DISCOVERY_ERRORS:
            return f"{message} (error_code={code})"
    return message


def load_resource_failures(report: dict):
    """Print only reviewed codes and bounded numeric summaries from failed runs."""
    acceptance = report.get("acceptance")
    checks = acceptance.get("checks") if isinstance(acceptance, dict) else None
    if isinstance(checks, dict):
        for key in sorted(PROCESS_CHECKS):
            if checks.get(key) is False:
                yield "failed_process_check=" + key
    resources = report.get("resources")
    if isinstance(resources, dict):
        for scope, reviewed in (
            ("daemon_tree_clock", ("tree_clock_unavailable", "tree_clock_multiplexed",
                                   "tree_clock_stalled_or_reversed", "tree_clock_inconsistent")),
            ("cli_children", ("kernel_usage_mismatch", "incomplete_invocation")),
            ("cli_cold_children", ("kernel_usage_mismatch", "incomplete_invocation")),
            ("cli_warmup_children", ("kernel_usage_mismatch", "incomplete_invocation")),
        ):
            stats = resources.get(scope)
            issues = stats.get("issues") if isinstance(stats, dict) else None
            if isinstance(issues, list):
                for code in reviewed:
                    if code in issues:
                        yield f"{scope}={code}"
    observation = report.get("observation")
    points = observation.get("rss_since_stream_epoch") if isinstance(observation, dict) else None
    if not isinstance(points, list) or not 32 <= len(points) <= 10000:
        return
    end = LOAD_PROFILE["warmup"] + LOAD_PROFILE["duration"]
    buckets = [[], [], []]
    last = None
    for point in points:
        if not isinstance(point, list) or len(point) != 2:
            return
        at, mib = point
        if (type(at) not in (int, float) or type(mib) not in (int, float)
                or not 0 < mib <= 2**20 or mib * 1024 % 1
                or not (at <= 0 if last is None else 0 < at - last <= 10)):
            return
        last = at
        if end - 180 <= at < end:
            buckets[int((at - (end - 180)) // 60)].append(int(mib * 1024))
    if last >= end and all(len(bucket) >= 2 for bucket in buckets):
        yield "rss_medians_kib=" + ",".join(f"{median(bucket):.1f}".removesuffix(".0") for bucket in buckets)


def load_failures(report: dict):
    yield from load_resource_failures(report)
    # Successful requests alone can have a low P99 even during a large outage.
    # Keep the denominator and failures separate. Never echo error_codes or IDs.
    streams = report.get("streams")
    if isinstance(streams, dict):
        errors = streams.get("errors")
        if type(errors) is int and 0 <= errors < 2**31:
            yield f"stream_errors={errors}"
    requests = report.get("requests")
    if not isinstance(requests, dict):
        return
    profile = LOAD_PROFILE
    ws = profile["duration"] * profile["connections"] * profile["request_rate"]
    for kind, limit in (("persistent", ws), ("cli", profile["duration"] * profile["short_rate"])):
        row = requests.get(kind)
        if not isinstance(row, dict):
            continue
        counts = [row.get(k) for k in ("succeeded", "errors", "timeouts", "overload", "offered")]
        if all(type(n) is int and 0 <= n <= limit for n in counts) and sum(counts[:-1]) == counts[-1]:
            passed, errors, timeouts, overload, offered = counts
            yield (f"{kind}_succeeded={passed}/{offered} {kind}_errors={errors} "
                   f"{kind}_timeouts={timeouts} {kind}_overload={overload}")
    for operation in ("inspect", "logs", "project_ls", "workspace_ls"):
        row = requests.get("persistent." + operation)
        if not isinstance(row, dict) or row.get("samples_truncated") is not False:
            continue
        samples, count = row.get("latency_samples_ms"), row.get("succeeded")
        if (isinstance(samples, list) and type(count) is int and 0 < count == len(samples) <= ws
                and all(type(v) in (int, float) and 0 < v <= profile["duration"] * 1000 for v in samples)):
            # ceil(0.99 * count) - 1, using the scheduled-to-completion samples.
            # Keep completion order on ties. Both intervals must belong to
            # this exact request, not to separate percentile calculations.
            index = sorted(range(count), key=samples.__getitem__)[(99 * count - 1) // 100]
            p99 = samples[index]
            yield f"ws_{operation}_success_p99_ms={p99:.3f}"
            services = row.get("service_samples_ms")
            if (isinstance(services, list) and len(services) == count
                    and all(type(s) in (int, float) and 0 < s <= t
                            for s, t in zip(services, samples, strict=True))):
                elapsed = services[index]
                yield f"ws_{operation}_p99_before_dispatch_ms={p99 - elapsed:.3f}"
                yield f"ws_{operation}_p99_after_dispatch_ms={elapsed:.3f}"


# Only these fixed group names can appear in a failed candidate annotation.
# Case failures and descendant cleanup errors are independent observations.
FULL_GROUPS = {
    "python": {
        "gate": ("scripts/qualification/gate/",),
        "qualification": ("scripts/qualification/",),
        "cpu": ("scripts/tests/test_bench_cpu",),
        "bench": ("scripts/tests/test_bench_",),
        "parity": ("scripts/tests/test_parity_",),
        "release": ("scripts/tests/test_release_", "scripts/release_", "scripts/tests/test_auto_deploy_"),
        "restart": ("scripts/restart_", "scripts/tests/test_restart_"),
        "cutover": ("tests/test_cutover_",),
        "coverage": ("scripts/coverage95/",),
    },
    "rust": {name: ("paseo-" + name + ":",) for name in
             ("cli", "daemon", "git", "protocol", "providers", "pty", "relay", "storage")},
    "scenario": {
        "providers": ("crates/paseo-providers/",),
        "cli": ("scripts/cli_", "scripts/completions/", "scripts/shell_"),
        "sdk": ("scripts/sdk_",),
        "cutover": ("scripts/cutover_",),
        "compat": ("scripts/rp-3h-",),
        "oracle": ("scripts/rp-", "tests/rp-"),
        "release": ("scripts/release_", "scripts/upgrade_"),
        "ws": ("scripts/ws_",),
        "relay": ("scripts/relay_",),
    },
}


def full_group(shard):
    family, _, source = shard.partition(":")
    if family in FULL_GROUPS:
        for name, prefixes in FULL_GROUPS[family].items():
            if source.startswith(prefixes):
                return family + "_" + name
        return family + "_other"


def full_diagnostics(report: dict):
    """Expose counts by reviewed family, never a raw test or shard name."""
    if report.get("ok") is not False:
        return
    errors = report.get("errors")
    if isinstance(errors, list):
        for family in sorted(FULL_FAMILIES):
            if any(isinstance(row, dict) and row.get("reason") == "orphaned_descendant"
                   and isinstance(row.get("shard"), str) and row["shard"].partition(":")[0] == family
                   for row in errors):
                yield "orphan_family=" + family
    shards = report.get("shards")
    if not isinstance(errors, list) or not isinstance(shards, list) or report.get("complete") is not True:
        return
    orphans = {row["shard"] for row in errors if isinstance(row, dict)
               and row.get("reason") == "orphaned_descendant" and isinstance(row.get("shard"), str)}
    seen = set()
    counts, groups, cleanup = {}, {}, {}
    for item in shards:
        if not isinstance(item, dict) or not isinstance(item.get("shard"), str):
            return
        shard = item["shard"]
        family = shard.partition(":")[0]
        cases = item.get("cases")
        if (not shard or shard in seen or not isinstance(cases, dict) or not cases
                or type(item.get("expected")) is not int or item["expected"] != len(cases)
                or any(state not in ("passed", "skipped", "failed") for state in cases.values())):
            return
        seen.add(shard)
        failures = sum(value == "failed" for value in cases.values())
        counts[family] = counts.get(family, 0) + failures
        if group := full_group(shard):
            if failures:
                groups[group] = groups.get(group, 0) + failures
            if shard in orphans:
                cleanup[group] = cleanup.get(group, 0) + 1
    failed = report.get("failed")
    if type(failed) is int and 0 <= failed == sum(counts.values()) < 2**31:
        for family in sorted(FULL_FAMILIES):
            if counts.get(family):
                yield "failed_" + family + "=" + str(counts[family])
        for label, values in (("failed_cases", groups), ("orphan_shards", cleanup)):
            if values:
                yield label + "=" + ",".join(f"{k}:{v}" for k, v in sorted(values.items()))


def summary(suite: str, path: Path, *, identity: dict | None = None) -> str:
    try:
        report = read_record(path)
    except (OSError, ValueError, RecursionError):
        return "missing or invalid report"
    if report.get("suite") != suite:
        return "wrong suite in report"
    if identity is not None:
        try:
            report_counts(report, suite, identity)
        except GateError:
            return "invalid report identity or counts"
    fields = []
    for name in ("total", "passed", "failed", "skipped"):
        count = report.get(name)
        if type(count) is int and 0 <= count < 2**31:
            fields.append(f"{name}={count}")
    if report.get("ok") is True:
        fields.append("success claim rejected")
    if suite == "full":
        first = report.get("first_failure")
        code = first.get("reason") if isinstance(first, dict) else None
        shard = first.get("shard") if isinstance(first, dict) else None
        if isinstance(shard, str) and shard.partition(":")[0] in FULL_FAMILIES:
            fields.append("family=" + shard.partition(":")[0])
    else:
        code = report.get("error")
    if isinstance(code, str) and code in ERROR_CODES.get(suite, ()):
        fields.append(f"error_code={code}")
    # A completed case and its process tree have independent outcomes. A
    # simultaneous test failure takes precedence in C's first_failure.
    if suite == "full" and isinstance(report.get("errors"), list):
        fields.extend(full_diagnostics(report))
        errors = report["errors"]
        extra = {reason for item in errors if isinstance(item, dict)
                 and isinstance(reason := item.get("reason"), str) and reason in PROCESS_ERRORS and reason != code}
        if extra:
            fields.append("process_errors=" + ",".join(sorted(extra)))
        # A checkpoint counts pending cases as failed. Its final error signals
        # interruption even when an earlier shard owns first_failure.
        if (report.get("ok") is False and report.get("complete") is False and errors
                and isinstance(errors[-1], dict) and errors[-1].get("reason") == "run_incomplete"):
            stage = report.get("stage")
            fields.append("checkpoint_stage=" + (stage if stage in FULL_STAGES else "unknown"))
            executed = report.get("executed")
            if type(executed) is int and 0 <= executed < 2**31:
                fields.append(f"executed={executed}")
    # Only emit names from the independent plan. Never echo a runner's
    # error text, unknown IDs, source paths or the raw payload.
    checks = report.get("checks")
    if suite == "smoke" and isinstance(checks, list):
        for item in checks:
            if isinstance(item, dict) and item.get("status") == "failed" and item.get("name") in SMOKE_CHECKS:
                fields.append("failed_check=" + item["name"])
                break
    checks = report.get("qualification_checks")
    if suite == "load" and isinstance(checks, dict):
        failed = sorted(key for key in LOAD_CHECKS if checks.get(key) is False)
        if failed:
            fields.append("failed_checks=" + ",".join(failed))
        if failed and report.get("ok") is False:
            fields.extend(load_failures(report))
    return " ".join(fields) or "no recognized failure details"


def candidate_summary(arch: str, suite: str, path: Path) -> str:
    # A failed process cannot issue evidence. Recheck the same inputs as the
    # signer before attributing any of its diagnostics to this matrix cell.
    try:
        from sources import require_clean
        run = Run.current("check-report")
        pins = dependencies(json.loads(os.environ["GATE_NEEDS"], object_pairs_hook=unique), "build")
        directory, marker, receipt = qualification_inputs(arch, suite, path, pins)
        require_native(arch)
        require_clean()
        read_preflight(marker, receipt)
        identity, _ = check_package(directory, arch, run, pins)
        return summary(suite, path, identity=identity)
    except Exception:
        # Never forward child data, archive errors or paths into annotations.
        return "unverified candidate inputs"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--arch", choices=ARCHES, required=True)
    parser.add_argument("--suite", choices=SUITES, required=True)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--status", type=int, required=True)
    args = parser.parse_args()
    message = candidate_summary(args.arch, args.suite, args.report)
    print(f"::error::{args.arch}/{args.suite} failed (exit {args.status}) {message}")
