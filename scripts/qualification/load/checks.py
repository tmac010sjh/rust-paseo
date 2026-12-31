"""Recompute a single native release qualification; never use exit zero as a pass."""
from __future__ import annotations

from collections import Counter
import hashlib
import math
from pathlib import Path
import re
import statistics
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from bench_audit_stream_integrity import FROZEN, OPERATIONS, audit_row, count, number
from benchlib import load, model
from benchlib.release import PEER

TARGETS = {"aarch64-unknown-linux-gnu": "aarch64", "x86_64-unknown-linux-gnu": "x86_64"}
REQUIRED = ("no_request_failures", "all_connections_streaming", "streams_intact", "daemon_alive",
            "resource_samples_complete", "release_artifacts_unchanged", "first_events_valid",
            "whole_run_streams_intact", "provider_sources_healthy")
# Bind to the driver in the checkout. A report must never select the older contract.
PROCESS_CHECKS = (("tree_clock_complete", "provider_samples_complete", "process_accounting_complete")
                  if hasattr(load, "TreeResourceMonitor") else ())
TIMEOUT_PHASES = getattr(model, "TIMEOUT_PHASES", ())
CLI_TOTALS = ("invocations", "accounted_invocations", "successful_invocations")
CLI_FAILURES = ("failed_invocations", "timed_out_invocations", "cancelled_invocations", "collection_errors")
CLI_COLLECTOR_SCOPE = "isolated_lifecycle_collector_processes"
CLI_CHILD_SCOPE = "short_lived_cli_children_wait4_disjoint_subtrees"
CLI_SCOPES = {
    "cli_children": (FROZEN["duration"] * FROZEN["short_rate"], CLI_FAILURES + ("cancelled_during_acquire",)),
    "cli_cold_children": (FROZEN["cold_runs"], CLI_FAILURES),
}
SYSTEM_TIME_FIELDS = {
    "daemon_load": "system_cpu_seconds", "provider_load": "system_cpu_seconds",
    "driver_load": "system_cpu_seconds", "cli_children": "system_seconds", "cli_collector": "system_seconds",
}
THRESHOLDS = ("persistent_each_operation_p99_lt_50ms", "idle_rss_lt_35mib", "cli_cold_p99_lt_15ms")
MAX_AGE_NS = 24 * 3600 * 10**9
RSS_WINDOW_END = FROZEN["warmup"] + FROZEN["duration"]


def finite_tree(value):
    if isinstance(value, float):
        return math.isfinite(value)
    if isinstance(value, dict):
        return all(isinstance(k, str) and finite_tree(v) for k, v in value.items())
    if isinstance(value, list):
        return all(finite_tree(v) for v in value)
    return value is None or type(value) in (str, bool) or (type(value) is int and value.bit_length() <= 64)


def mapping(value):
    return value if isinstance(value, dict) else {}


def matches(pattern, value):
    return isinstance(value, str) and re.fullmatch(pattern, value) is not None


def driver_accepts_config(config):
    # Frozen values alone compare equal for 50 and 50.0. Enforce the driver's
    # integer fields too, without filling in missing fields from its defaults.
    try:
        return model.BenchConfig(**config).to_dict() == config
    except (TypeError, ValueError):
        return False


def github_attempt(run, attempt):
    """Workflow inputs are decimal strings, load reports use an integer attempt."""
    if not matches(r"[1-9][0-9]{0,19}", run):
        return None
    if matches(r"[1-9][0-9]{0,19}", attempt):
        attempt = int(attempt)
    if count(attempt) and 0 < attempt < 2**64:
        return attempt
    return None


def run_identity(row):
    run, attempt = row.get("run_id"), row.get("run_attempt")
    if not count(attempt) or attempt < 1:
        return False
    if row.get("origin") == "github":
        return github_attempt(run, attempt) is not None
    return (row.get("origin") == "local" and attempt == 1 and
            matches(r"local-[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}", run))


def rss_trend(points):
    """Three complete minutes ending at peer epoch + warmup + formal window."""
    if not isinstance(points, list) or len(points) < 32:
        return None
    buckets = [[], [], []]
    tail_start = RSS_WINDOW_END - 60 * len(buckets)
    previous = None
    for point in points:
        if not isinstance(point, list) or len(point) != 2:
            return None
        t, rss = point
        if (number(t) is None or number(rss) is None or rss <= 0 or not (rss * 1024 % 1 == 0)
                or (previous is not None and not 0 < t - previous <= 10)):
            return None
        previous = t
        if tail_start <= t < RSS_WINDOW_END:
            buckets[int((t - tail_start) // 60)].append(rss)
    if (points[0][0] > 0 or previous < RSS_WINDOW_END
            or any(len(b) < 2 for b in buckets)):
        return None
    medians = [statistics.median(bucket) for bucket in buckets]
    drift = medians[-1] - medians[0]
    # For three equally spaced samples the least-squares slope is (y2-y0)/2.
    return {"median_mib": medians, "drift_mib": drift, "slope_mib_per_min": drift / 2,
            "samples": len(points), "stable": drift <= 2 and drift / 2 <= .1}


def interleaved_completions(aggregate, operations):
    """Assign each aggregate entry to exactly one operation, preserving order."""
    # Equal timing pairs can make several next operations possible. A cursor
    # tuple describes the same remaining work however we reached it.
    pending = [(0,) * len(operations)]
    visited = set()
    while pending:
        cursors = pending.pop()
        if cursors in visited:
            continue
        index = sum(cursors)
        if index == len(aggregate):
            return True  # Caller already reconciled the complete multiset.
        if len(visited) >= model.MAX_SAMPLES:
            return False  # Bound ambiguous input. Never accept an unproven order.
        visited.add(cursors)
        for i, (samples, cursor) in enumerate(zip(operations, cursors)):
            if cursor < len(samples) and samples[cursor] == aggregate[index]:
                pending.append(cursors[:i] + (cursor + 1,) + cursors[i + 1:])
    return False


def completion_samples(requests, kind):
    """offer_load appends each successful pair to both buckets without yielding."""
    def pairs(name):
        item = requests[name]
        return list(zip(item["latency_samples_ms"], item["service_samples_ms"], strict=True))

    aggregate = pairs(kind)
    buckets = {kind: aggregate}
    remaining = Counter(aggregate)
    for op in OPERATIONS:
        key = f"{kind}.{op}"
        samples = buckets[key] = pairs(key)
        # Each operation is a subsequence in completion order, even with ties.
        cursor = iter(aggregate)
        if not all(pair in cursor for pair in samples):
            return None
        remaining.subtract(samples)
    if any(remaining.values()):
        return None
    # With unique pairs the subsequences already use disjoint slots. With a
    # single repeated value any partition of the right sizes works.
    if 1 < len(remaining) < len(aggregate):
        operations = [buckets[f"{kind}.{op}"] for op in OPERATIONS]
        if not interleaved_completions(aggregate, operations):
            return None
    return buckets


def request_samples(row):
    elapsed, requests = row["elapsed_seconds"], row["requests"]
    if number(elapsed) is None or elapsed < 300:
        return False
    for name, bucket in requests.items():
        if TIMEOUT_PHASES:
            phases = mapping(bucket.get("timeout_phases"))
            if phases.keys() != set(TIMEOUT_PHASES) or any(not count(n) or n for n in phases.values()):
                return False
        # Real WS round trips and spawned processes consume monotonic time.
        # A zero scheduling gap is valid, a zero service interval is not.
        services = bucket["service_samples_ms"]
        if (bucket["error_codes"] != {} or not isinstance(services, list) or not services
                or any(number(v) is None or v <= 0 for v in services)
                or any(number(v) is None or v <= 0 for field in ("latency", "service")
                       for v in bucket[field].values())):
            return False
        rate = bucket["throughput_rps"]
        if name == "cold_start":
            # cold.success(start, start, completed) has no scheduling gap.
            if rate is not None or bucket["latency_samples_ms"] != bucket["service_samples_ms"]:
                return False
        elif number(rate) is None or not math.isclose(rate, bucket["succeeded"] / elapsed, rel_tol=1e-12):
            return False

    return all(completion_samples(requests, kind) is not None for kind in ("persistent", "cli"))


def thresholds_pass(row, audit):
    aggregate = row["requests"]["persistent"]["latency"]["p99_ms"]
    return (number(aggregate) is not None and 0 <= aggregate < 50
            and all(audit["threshold_checks"][k] is True for k in THRESHOLDS))


def sampled(stats):
    return (count(stats.get("samples")) and stats["samples"] >= 2
            and count(stats.get("missing_samples")) and stats["missing_samples"] == 0
            and stats.get("complete", not PROCESS_CHECKS) is True)


def cli_accounted(stats, expected, failures):
    return (stats.get("complete") is True and stats.get("workload_successful") is True
            and stats.get("kernel_usage_matches") is True and stats.get("issues") == []
            and all(count(stats.get(k)) and stats[k] == expected for k in CLI_TOTALS)
            and all(count(stats.get(k)) and stats[k] == 0 for k in failures))


def cli_exit_scope(stats):
    return (stats.get("scope") == CLI_CHILD_SCOPE
            and stats.get("coverage") == "each_reaped_cli_exit_subtree")


def cli_scopes_match(resources):
    """A collector invocation is not itself evidence of a reaped CLI exit."""
    return (all(cli_exit_scope(mapping(resources.get(name))) for name in CLI_SCOPES)
            and mapping(resources.get("cli_collector")).get("scope") == CLI_COLLECTOR_SCOPE)


def warmup_accounted(resources):
    """Check the separate pre-measurement ledger without pooling its outcomes."""
    children = mapping(resources.get("cli_warmup_children"))
    collector = mapping(resources.get("cli_warmup_collector"))
    expected = FROZEN["warmup"] * FROZEN["short_rate"]
    if (not cli_exit_scope(children) or collector.get("scope") != CLI_COLLECTOR_SCOPE
            or not all(s.get("complete") is True and s.get("issues") == []
                       and count(s.get("invocations")) and s["invocations"] == expected
                       for s in (children, collector))
            or children.get("kernel_usage_matches") is not True
            or not all(count(children.get(k)) for k in CLI_TOTALS + CLI_FAILURES)):
        return False
    failed = children["failed_invocations"]
    return (children["collection_errors"] == 0 and children["accounted_invocations"] == expected
            and children["successful_invocations"] + failed == expected
            and children.get("workload_successful") is (failed == 0)
            and max(children["timed_out_invocations"], children["cancelled_invocations"]) <= failed)


def kernel_accounted(resources, elapsed):
    """Rebuild the measured system time from the driver's five disjoint scopes."""
    collector = mapping(resources.get("cli_collector"))
    kernel = mapping(resources.get("kernel_load"))
    invocations = collector.get("invocations")
    # cli_accounted independently enforces the fixed 6,000 measured invocations.
    if (not count(invocations) or not invocations
            or invocations != mapping(resources.get("cli_children")).get("accounted_invocations")
            or collector.get("issues") != [] or kernel.get("complete") is not True):
        return False
    # Use the canonical field for each scope. The tree, cold and warmup
    # summaries overlap other scopes or fall outside this measurement.
    scopes = []
    for name, field in SYSTEM_TIME_FIELDS.items():
        stats = mapping(resources.get(name))
        seconds = number(stats.get(field))
        if stats.get("complete") is not True or seconds is None or seconds < 0:
            return False
        scopes.append({"complete": True, field: seconds})
    expected = load.kernel_resource_scope(scopes, elapsed)
    return (expected["complete"] is True and all(
        type(kernel.get(key)) is type(value) and kernel.get(key) == value for key, value in expected.items()
        if value is not None))


def process_accounting(row):
    from benchlib.tree_clock import verified_clock

    resources = row["resources"]
    checks = row["acceptance"]["checks"]
    source = mapping(resources.get("daemon_tree_clock"))
    clock = mapping(verified_clock(source))
    elapsed = number(row.get("elapsed_seconds"))
    provider = mapping(resources.get("provider_load"))
    # Both snapshots enclose offer_load and its drain, entirely after warmup.
    return (all(checks.get(k) is True for k in PROCESS_CHECKS)
            and clock.get("complete") is True and source.get("issues") == []
            and elapsed is not None and FROZEN["duration"] <= elapsed <= clock["window_seconds"]
            and fits_load_phase(row, clock["window_seconds"])
            and resources["daemon_tree"].get("issues") == {}
            and sampled(resources["daemon_tree"])
            and provider.get("scope") == "owned_provider_pid_set" and process_samples(provider)
            and kernel_accounted(resources, elapsed)
            and all(cli_accounted(mapping(resources.get(k)), expected, failures)
                    for k, (expected, failures) in CLI_SCOPES.items()))


def process_samples(stats):
    fields = ("rss_mean_mib", "rss_max_mib", "vmhwm_mib", "cpu_mean_pct", "cpu_peak_pct")
    return (sampled(stats) and all(number(stats.get(k)) is not None and stats[k] >= 0 for k in fields)
            and 0 < stats["rss_mean_mib"] <= stats["rss_max_mib"] and stats["vmhwm_mib"] > 0)


def resource_samples(row):
    scopes = ("daemon_idle", "daemon_load", "driver_load")
    return (all(process_samples(row["resources"][scope]) for scope in scopes)
            and (not PROCESS_CHECKS or process_accounting(row)))


def measurement_excludes_startup(row):
    """Each real subscription delivered sequence 1 *before* the measured window."""
    diag = mapping(row.get("stream_diagnostics"))
    whole = mapping(mapping(diag.get("whole_run")).get("by_connection"))
    measured = mapping(mapping(row.get("streams")).get("by_connection"))
    keys = {str(i) for i in range(FROZEN["connections"])}
    return (whole.keys() == measured.keys() == keys and all(
        count(measured[k]) and count(whole[k]) and 0 < measured[k] < whole[k] for k in keys))


def lifecycle_clean(row):
    lifecycle = mapping(row.get("lifecycle"))
    return lifecycle.get("owned_daemon_reaped") is True and lifecycle.get("temporary_root_removed") is True


def observer_clean(observed):
    counts = mapping(observed.get("orphan_counts"))
    return (observed.get("no_orphans") is True and observed.get("probe_root_removed") is True
            and counts.keys() == {"exited", "running"} and all(count(n) and n == 0 for n in counts.values()))


def peer_progress(row):
    """Audit the observer's relative timestamps without trusting a final health flag."""
    observed = mapping(row.get("observation"))
    rss, samples = observed.get("rss_since_stream_epoch"), observed.get("peer_progress")
    if not isinstance(samples, list) or not samples or rss_trend(rss) is None:
        return None
    windows = [(t, following[0]) for (t, _), following in zip(rss, rss[1:])
               if FROZEN["warmup"] <= t < RSS_WINDOW_END]
    agents = mapping(mapping(row.get("stream_diagnostics")).get("by_agent"))
    return summarize_peers(samples, windows, agents)


def summarize_peers(samples, windows, agents):
    """One complete read per in-window RSS timestamp, in the same order."""
    if len(samples) != len(windows):
        return None
    sources = {str(i): {"max_age_ms": None, "last_emitted": None, "first_failure": None}
               for i in range(FROZEN["agents"])}
    previous = {}
    complete = 0
    for sample, (start, following) in zip(samples, windows):
        if not isinstance(sample, list) or len(sample) != 3:
            return None
        at, end, states = sample
        if (number(at) != start or number(end) is None or not at <= end <= following
                or not isinstance(states, list)):
            return None
        if end >= RSS_WINDOW_END and states == []:
            continue
        if end >= RSS_WINDOW_END or len(states) != len(sources):
            return None
        complete += 1
        for index, state in enumerate(states):
            info = sources[str(index)]
            if not isinstance(state, list) or len(state) != 2:
                info["first_failure"] = info["first_failure"] or {"at_s": at, "reason": "missing_state"}
                continue
            seq, updated = state
            if not count(seq) or seq == 0 or number(updated) is None or not 0 <= updated <= end:
                return None
            # Use the time *before* opening the files. A descheduled observer
            # must not charge its own read time to any of the ten providers.
            age = max(0, at - updated)
            info["max_age_ms"] = max(info["max_age_ms"] or 0, age * 1000)
            info["last_emitted"] = seq
            if (seq - 1) / FROZEN["stream_hz"] > updated:
                reason = "ahead_of_schedule"
            elif index in previous and previous[index] != state and not (
                    previous[index][0] < seq and previous[index][1] < updated):
                reason = "inconsistent_progress"
            elif age > FROZEN["timeout"]:
                reason = "stale_state"
            else:
                reason = None
            if reason and not info["first_failure"]:
                info["first_failure"] = {"at_s": at, "reason": reason, "emitted": seq}
            previous[index] = state
    for key, info in sources.items():
        final = mapping(mapping(agents.get(key)).get("source")).get("emitted")
        if not count(final) or info["last_emitted"] is None or final < info["last_emitted"]:
            info["first_failure"] = info["first_failure"] or {"reason": "invalid_final_state"}
    return {"samples": complete, "sources": sources,
            "ok": complete > 0 and all(v["first_failure"] is None for v in sources.values())}


def stream_budget(row):
    """Upper bound in seconds. Connecting and subscribing consume some of this too."""
    life = row["lifecycle"]
    wall = life["total_wall_seconds"]
    startup, shutdown = life["startup_seconds"], life["shutdown_seconds"]
    # benchlib.load.run_benchmark performs cold starts sequentially before subscribing.
    cold = row["requests"]["cold_start"]["latency_samples_ms"]
    if (not all(number(t) is not None and t > 0 for t in (startup, shutdown, wall))
            or not isinstance(cold, list) or len(cold) != FROZEN["cold_runs"]
            or any(number(t) is None or t < 0 for t in cold)):
        return None
    return wall - (startup + shutdown + FROZEN["idle_seconds"] + math.fsum(cold) / 1000)


def stream_schedule(row, budget):
    """Cross-check the producer schedule independently of the reported totals."""
    if number(budget) is None or budget <= 0:
        return False
    target = row["benchmark_target"]
    diag = row["stream_diagnostics"]

    # Peer.produce emits seq 1 at epoch and seq n at or after epoch+(n-1)/hz.
    # A periodic source snapshot can legitimately lag the final reader sequence.
    def possible(n):
        return count(n) and 0 < n and (n - 1) / FROZEN["stream_hz"] <= budget

    for field in ("active_provider_processes", "active_provider_threads"):
        if not count(target[field]) or target[field] != FROZEN["agents"]:
            return False
    for index in range(FROZEN["agents"]):
        agent = diag["by_agent"][str(index)]
        readers = agent["subscriptions"]
        source = agent["source"]
        age_ms = number(source.get("state_age_ms"))
        if (not isinstance(readers, list) or not all(count(i) for i in readers)
                or readers != list(range(index, FROZEN["connections"], FROZEN["agents"]))
                or not count(agent["subscriptions_with_events"]) or agent["subscriptions_with_events"] != len(readers)
                or source.get("error_code", False) is not None or not possible(source["emitted"])
                or age_ms is None or not 0 <= age_ms <= FROZEN["timeout"] * 1000):
            return False
        # Peer.state follows the flush. ReleaseTarget rounds the age to 0.1 ms.
        earliest = (source["emitted"] - 1) / FROZEN["stream_hz"]
        if earliest + max(0, age_ms - .05) / 1000 > budget:
            return False
        for i in readers:
            sub = diag["by_subscription"][str(i)]
            if not possible(sub["last_seq"]) or sub.get("error_codes") != {}:
                return False
    return True


def fits_load_phase(row, seconds):
    budget = stream_budget(row)
    if budget is None:
        return False
    # run_benchmark awaits wait_first() before starting the warmup. All
    # subscriptions share the same clock origin, so only the longest wait counts.
    readers = mapping(mapping(row.get("stream_diagnostics")).get("by_subscription"))
    if readers.keys() != {str(i) for i in range(FROZEN["connections"])}:
        return False
    first = [number(mapping(sub).get("first_event_after_ms")) for sub in readers.values()]
    if any(t is None or not 0 <= t <= FROZEN["timeout"] * 1000 for t in first):
        return False
    return (number(seconds) is not None and seconds >= FROZEN["duration"]
            and max(first) / 1000 + FROZEN["warmup"] + seconds <= budget)


def measured_window(row, observed):
    wall = row["lifecycle"]["total_wall_seconds"]
    driver = observed["driver_wall_seconds"]
    outer = (row["finished_unix_ns"] - row["started_unix_ns"]) / 1e9
    return (fits_load_phase(row, row["elapsed_seconds"]) and number(driver) is not None and wall <= driver <= outer
            and observed["rss_since_stream_epoch"][-1][0] - observed["rss_since_stream_epoch"][0][0] <= wall)


def evidence_checks(row, now_ns):
    """Fixed checklist for success and failure, even for a partial checkpoint."""
    started, finished = row.get("started_unix_ns"), row.get("finished_unix_ns")
    target = mapping(row.get("benchmark_target"))
    env = mapping(row.get("environment"))
    observed = mapping(row.get("observation"))
    acceptance = mapping(row.get("acceptance"))
    reported = mapping(acceptance.get("checks"))
    thresholds = mapping(acceptance.get("threshold_checks"))
    checks = {
        "schema": row.get("suite") == "load" and count(row.get("schema_version")) and row["schema_version"] == 1,
        "identity": (matches("[0-9a-f]{40}", row.get("sha")) and matches("[0-9a-f]{64}", row.get("archive_sha256"))
                     and matches("[0-9a-f]{64}", row.get("package_binary_sha256")) and run_identity(row)),
        "fresh_timestamps": (count(started) and count(finished) and 0 < started < finished <= now_ns
                             and now_ns - started <= MAX_AGE_NS),
        "native_linux": (env.get("platform") == "Linux" and isinstance(row.get("target"), str)
                         and row["target"] in TARGETS and env.get("machine") == TARGETS[row["target"]]),
        "benchmark_exit_zero": count(row.get("benchmark_exit_code")) and row["benchmark_exit_code"] == 0,
        "single_complete_round": (row.get("complete") is True and count(row.get("round")) and row["round"] == 1
                                  and not {"results", "error", "failed_stage", "failed_backend"}.intersection(row)),
        "real_release": row.get("backend") == "rust" and row.get("measurement_kind") == "paseo_release_benchmark",
        "self_test": row.get("self_test_passed") is True,
        "eligible": acceptance.get("eligible") is True,
        "acceptance_passed": acceptance.get("passed") is True and acceptance.get("reasons") == [],
        "gate_set": set(reported) == set(REQUIRED + PROCESS_CHECKS) and set(thresholds) == set(THRESHOLDS),
        **{f"check:{k}": reported.get(k) is True for k in REQUIRED},
        **{f"threshold:{k}": False for k in THRESHOLDS},
        "owned_exe": (observed.get("owned_exe_verified") is True and row.get("bytes_unchanged") is True
                      and matches("[0-9a-f]{64}", observed.get("live_binary_sha256"))
                      and observed["live_binary_sha256"] == row.get("package_binary_sha256")),
        "cleanup": lifecycle_clean(row) and observer_clean(observed),
        "offline_pi": (target.get("provider") == "pi" and target.get("provider_driver") == "same_offline_rpc_subprocess"
                       and target.get("direct_timeline_injection") is False
                       and mapping(peer_progress(row)).get("ok") is True),
        "rss_stable": mapping(rss_trend(observed.get("rss_since_stream_epoch"))).get("stable") is True,
        "duration": False, "request_samples": False, "resource_samples": False,
        "stream_integrity": False, "integrity": False, "measured_thresholds": False,
    }
    # The existing rp-4e audit recomputes the frozen schedule, operation counts,
    # deadlines, percentiles, stream sequence conservation, source and build
    # identities. Its consistency flag ALONE can also describe a failed run.
    try:
        audit = audit_row({**row, "target": target}, {
            "single_file_binary_sha256": row["package_binary_sha256"],
            "files_sha256": {"scripts/fixtures/bench_pi_peer.py": hashlib.sha256(PEER.read_bytes()).hexdigest()},
        })
        # Keep each limit separately auditable even if another limit already failed.
        for key in THRESHOLDS:
            checks[f"threshold:{key}"] = (thresholds.get(key) is True
                                          and audit["threshold_checks"][key] is True)
        checks["stream_integrity"] = (audit["stream_integrity_passed"] is True
                                      and measurement_excludes_startup(row)
                                      and stream_schedule(row, stream_budget(row)))
        checks["integrity"] = (audit["integrity_passed"] is True and audit["completed_300_seconds"] is True
                               and driver_accepts_config(row["config"])
                               and checks["stream_integrity"]
                               and (not PROCESS_CHECKS or (cli_scopes_match(row["resources"])
                                                           and warmup_accounted(row["resources"]))))
        checks["measured_thresholds"] = thresholds_pass(row, audit)
        checks["request_samples"] = request_samples(row)
        checks["resource_samples"] = resource_samples(row)
        checks["duration"] = measured_window(row, observed)
    except (AttributeError, IndexError, KeyError, TypeError, ValueError, ArithmeticError, OSError):
        # Invalid shape or missing evidence is never an empty successful check.
        pass
    return checks


def totals(checks):
    passed = sum(v is True for v in checks.values())
    return {"total": len(checks), "passed": passed, "failed": len(checks) - passed,
            "skipped": 0, "ok": bool(checks) and passed == len(checks)}


def finalize(row):
    row["finished_unix_ns"] = time.time_ns()
    checks = evidence_checks(row, time.time_ns())
    row.update(qualification_checks=checks, **totals(checks))
    return row


def validate_report(report, *, expected_sha=None, expected_target=None, expected_archive=None,
                    expected_binary=None, now_ns=None):
    if not isinstance(report, dict) or not finite_tree(report):
        return {"valid_document": False, "ok": False}
    checks = evidence_checks(report, time.time_ns() if now_ns is None else now_ns)
    declared = mapping(report.get("qualification_checks"))
    counts = totals(checks)
    checks["qualification_check_map"] = declared == checks and all(type(v) is bool for v in declared.values())
    checks["reported_counts_match"] = (
        all(type(report.get(k)) is type(v) and report[k] == v for k, v in counts.items())
        and type(report.get("ok")) is bool and report["ok"] is counts["ok"]
    )
    for key, expected in (("sha", expected_sha), ("target", expected_target), ("archive_sha256", expected_archive),
                          ("package_binary_sha256", expected_binary)):
        if expected is not None:
            checks[f"matches:{key}"] = report.get(key) == expected
    return {"checks": checks, **totals(checks)}
