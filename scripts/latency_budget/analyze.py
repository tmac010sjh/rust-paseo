"""Offline latency attribution for benchlib v1 (PRD rp-6c-latency-budget)."""

import argparse
from collections import Counter
from dataclasses import fields
import json
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from benchlib.model import BenchConfig, MAX_SAMPLES, OPERATIONS, percentile


LOAD_FIELDS = {f.name for f in fields(BenchConfig)}
FAMILIES = ("persistent", "cli")
GROUPS = (*FAMILIES, *(f"{kind}.{op}" for kind in FAMILIES for op in OPERATIONS), "cold_start")
BACKENDS = ("fixture", "rust", "node")
COUNTERS = ("offered", "succeeded", "errors", "timeouts", "overload")


def nonnegative_number(value):
    # Reject booleans, non-finite floats and integers outside the float range.
    return type(value) in (int, float) and 0 <= value <= sys.float_info.max


def metric(samples, budget_ms):
    over = sum(value >= budget_ms for value in samples)
    return {"p99_ms": percentile(samples, .99), "over_budget_count": over,
            "over_budget_ratio": over / len(samples)}


def analyze_bucket(bucket, budget_ms=50):
    """Analyze one RequestStats.report; only intact successful pairs have timings."""
    if not nonnegative_number(budget_ms) or not budget_ms:
        raise ValueError("invalid_budget")
    reasons = []
    result = {"passed": False, "reasons": reasons, "budget_ms": budget_ms,
              "samples": 0, "latency": None, "queue": None, "service": None,
              "over_budget_causes": None}
    if not isinstance(bucket, dict):
        reasons.append("missing_bucket")
        return result
    if not all(type(bucket.get(k)) is int and bucket[k] >= 0 for k in COUNTERS):
        reasons.append("invalid_counters")
        return result
    result.update((k, bucket[k]) for k in COUNTERS)
    succeeded = bucket["succeeded"]
    failed = bucket["errors"] + bucket["timeouts"] + bucket["overload"]
    if failed or bucket.get("error_codes") != {}:
        reasons.append("request_failures")
    if bucket["offered"] != succeeded + failed:
        reasons.append("unaccounted_requests")
        return result
    if bucket.get("samples_truncated") is not False or succeeded > MAX_SAMPLES:
        reasons.append("truncated_or_unknown")
        return result
    latency = bucket.get("latency_samples_ms")
    service = bucket.get("service_samples_ms")
    if not succeeded or not all(isinstance(a, list) and len(a) == succeeded
                                for a in (latency, service)):
        reasons.append("missing_or_unpaired_samples")
        return result

    queue = []
    causes = {"queue_only": 0, "service_only": 0, "both": 0, "combined": 0}
    for total, work in zip(latency, service, strict=True):
        if not nonnegative_number(total) or not nonnegative_number(work) or work > total:
            reasons.append("invalid_pair")
            return result
        # RequestStats appends both durations together, in completion order.
        wait = total - work
        queue.append(wait)
        if total >= budget_ms:
            if wait >= budget_ms:
                causes["both" if work >= budget_ms else "queue_only"] += 1
            else:
                causes["service_only" if work >= budget_ms else "combined"] += 1

    result.update(samples=succeeded, latency=metric(latency, budget_ms),
                  queue=metric(queue, budget_ms), service=metric(service, budget_ms),
                  over_budget_causes=causes)
    if result["latency"]["p99_ms"] >= budget_ms:
        reasons.append("p99_over_budget")
    result["passed"] = not reasons
    return result


def family_matches(requests, kind):
    """Completion order interleaves operations. Compare pairs, not marginals."""
    parent = requests[kind]
    children = [requests[f"{kind}.{op}"] for op in OPERATIONS]
    if any(parent[k] != sum(child[k] for child in children) for k in COUNTERS):
        return False

    def pairs(bucket):
        return zip(bucket["latency_samples_ms"], bucket["service_samples_ms"], strict=True)

    remaining = Counter(pairs(parent))
    for child in children:
        remaining.subtract(pairs(child))
    return not any(remaining.values())


def load_matches(config, groups):
    """The last offer must be inside the window and the next one outside it.

    Use offer_load's offsets rather than rounding a fractional rate * duration.
    This also catches a lost tail when both arrays AND counters were shortened.
    """
    def persistent_offset(index):
        turn, connection = divmod(index, config.connections)
        if turn == 0:
            return connection / (config.connections * config.request_rate)
        # Preserve offer_load's addition order at fractional window boundaries.
        previous = turn - 1
        return (connection / config.connections + previous + 1) / config.request_rate

    p = groups["persistent"]["offered"]
    c = groups["cli"]["offered"]
    return (persistent_offset(p - 1) < config.duration <= persistent_offset(p)
            and (c - 1) / config.short_rate < config.duration <= c / config.short_rate
            and groups["cold_start"]["offered"] == config.cold_runs)


def source_ok(row):
    acceptance = row.get("acceptance")
    if not isinstance(acceptance, dict):
        return False
    checks = acceptance.get("checks")
    # Fixtures and quick runs can pass diagnostics, never formal acceptance.
    return (row.get("self_test_passed") is True and isinstance(checks, dict)
            and bool(checks) and all(v is True for v in checks.values())
            and type(acceptance.get("eligible")) is bool
            and acceptance.get("passed") is acceptance["eligible"])


def analyze_run(row, budget_ms, cold_budget_ms):
    reasons = []
    backend = row.get("backend")
    number = row.get("round", 1)  # run_benchmark has no envelope or round.
    if backend not in BACKENDS or type(number) is not int or number <= 0:
        raise ValueError("invalid_run_identity")
    if (type(row.get("schema_version")) is not int or row["schema_version"] != 1
            or row.get("complete", True) is not True
            or "error" in row or not source_ok(row)):
        reasons.append("source_failed_or_incomplete")

    config = row.get("config")
    if (not isinstance(config, dict) or config.keys() != LOAD_FIELDS
            or not all(nonnegative_number(v) for v in config.values())):
        raise ValueError("invalid_load")
    load = BenchConfig(**config)
    requests = row.get("requests")
    if not isinstance(requests, dict):
        requests = {}
    groups = {}
    for key in GROUPS:
        limit = cold_budget_ms if key == "cold_start" else budget_ms
        groups[key] = analyze_bucket(requests.get(key), limit)
    if set(requests) != set(GROUPS) or not all(g["passed"] for g in groups.values()):
        reasons.append("request_groups_failed")
    if all(g["samples"] for g in groups.values()):
        if not load_matches(load, groups):
            reasons.append("load_count_mismatch")
        for kind in FAMILIES:
            if not family_matches(requests, kind):
                reasons.append(f"{kind}_operations_mismatch")
    return {"backend": backend, "round": number, "load": load.to_dict(),
            "groups": groups, "passed": not reasons, "reasons": reasons}


def analyze_report(report, budget_ms=50, cold_budget_ms=15):
    """Keep each target, round and load separate, including failed runs."""
    if not isinstance(report, dict):
        raise ValueError("invalid_report")
    reasons = []
    rows = report.get("results", [report])
    if not isinstance(rows, list) or not rows or not all(isinstance(r, dict) for r in rows):
        raise ValueError("missing_runs")
    if "results" in report:
        if (type(report.get("schema_version")) is not int or report["schema_version"] != 1
                or report.get("complete") is not True
                or "error" in report or "requests" in report):
            reasons.append("failed_or_incomplete_report")
        backend = report.get("backend")
        order = ("node", "rust") if backend == "compare" else (backend,)
        if len(rows) % len(order) or any(
            r.get("backend") != order[i % len(order)] or r.get("round") != i // len(order) + 1
            for i, r in enumerate(rows)
        ):
            reasons.append("missing_or_unpaired_rounds")
        acceptance = report.get("acceptance", {})
        if not isinstance(acceptance, dict) or (acceptance.get("eligible") is True
                                               and acceptance.get("passed") is not True):
            reasons.append("source_acceptance_failed")
    runs = [analyze_run(r, budget_ms, cold_budget_ms) for r in rows]
    if not all(run["passed"] for run in runs):
        reasons.append("failed_runs")
    return {"schema_version": 1, "scope": "latency_budget_diagnostic", "runs": runs,
            "passed": not reasons, "reasons": reasons}


def unique_object(items):
    obj = dict(items)
    if len(items) != len(obj):
        raise ValueError("duplicate_key")
    return obj


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report", type=Path, help="bench_high_concurrency JSON with raw samples")
    parser.add_argument("--budget-ms", type=float, default=50)
    parser.add_argument("--cold-budget-ms", type=float, default=15)
    args = parser.parse_args()
    try:
        with args.report.open(encoding="utf-8") as stream:
            report = json.load(stream, object_pairs_hook=unique_object)
        result = analyze_report(report, args.budget_ms, args.cold_budget_ms)
    except (OSError, ValueError, OverflowError, RecursionError):
        result = {"passed": False, "reasons": ["invalid_input"]}
    print(json.dumps(result, indent=2, allow_nan=False))
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
