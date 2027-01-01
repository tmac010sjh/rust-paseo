"""V1.1 frozen schedule, strict sample checks and unbiased group summaries."""
from fractions import Fraction
from hashlib import sha256
import json
from math import ceil
from statistics import median, quantiles

from fixture import CASES, WIDTH, agent, check, message
from measure import IO, STAGES

PAIRS = 20
HASHES = {
    "empty": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    "1k": "2d7a75d96ca97e0a7c86ff286db1386b40baed63d1cfc231a460bf779a364ab3",
    "10k": "bb2f578a9f17904682714a3ab3fa6425f29c7a89828b79b4fbea0706acc09bfc",
    "10k_cli": "e18eb980b5693a2bd8947d02ee9a3b4169cf7794bf2b7c0a777463ce798a2599",
    "multi": "ac9824715fab3ffb88382fbeb98aa47768965d7ca6fe7f91b5701337c943307d",
}
FLOORS = {"hwm_kib": 1024, "rchar": 65536, "syscr": 32, "read_bytes": 1048576}
TIMES = [stage + "_ms" for stage in STAGES] + ["to_list_ms", "to_tail_ms"]
TOTALS = {f"{stage}_{key}": key for stage in ("tail", "hot_tail") for key in FLOORS}


def samples_sha256(samples):
    return sha256(json.dumps(samples, sort_keys=True, allow_nan=False).encode()).hexdigest()


def schedule():
    # A truncated plan must fail even when the collector and analyzer share it.
    cases = list(HASHES)
    check(cases == ["empty", "1k", "10k", "10k_cli", "multi"] and set(cases) == set(CASES)
          and PAIRS == 20 and WIDTH == 50, "frozen plan changed")
    for pair in range(PAIRS):
        shift = pair % len(cases)
        for case in cases[shift:] + cases[:shift]:
            for arm in ("BA" if pair % 2 else "AB"):
                yield pair, case, arm


def validate(sample):
    case = sample["case"]
    count, rows = CASES[case]
    check(sample["phase"] == "complete" and sample["history_sha256"] == HASHES[case], "fixture integrity")
    check(sample["ids"] == [agent(i) for i in range(count)], "session list")
    check(type(sample["tail_items"]) is int and type(sample["stale_resets"]) is int, "invalid read counts")
    check(sample["last_id"] == (message(0, rows)["messageId"] if rows else None)
          and sample["tail_items"] == min(rows, WIDTH), "tail evidence")
    anchors = [rows - 2 * WIDTH + 1, rows - WIDTH, rows - WIDTH + 1, rows] if rows else []
    check(sample["anchors"] == [anchors] * count
          and all(type(seq) is int for bounds in sample["anchors"] for seq in bounds)
          and sample["stale_resets"] == (count if rows else 0), "cursor evidence")
    if case == "10k_cli":
        bounds = sample.get("split_anchors")
        check(bounds == [[4997, 5000], [4997, 5000]] and all(type(seq) is int for pair in bounds for seq in pair),
              "merged cursor evidence")
    else:
        check("split_anchors" not in sample, "unexpected merged cursor evidence")
    check("projection_rejection" not in sample and "restart_projection_rejection" not in sample,
          "raw vs projected contract" if case == "10k" else "logs required")
    if case == "10k":
        counts = sample.get("projected_tail_items")
        probes = sample.get("budget_probe")
        check(sample["reader"] == "ws_canonical" and counts == [WIDTH, WIDTH]
              and all(type(n) is int for n in counts)
              and probes == [dict(rejection="INTERNAL_ERROR: projection budget", recovered=WIDTH)] * 2
              and all(type(probe["recovered"]) is int for probe in probes),
              "raw vs projected contract")
        epochs = sample.get("canonical_epochs")
        check(epochs == [0, 0, 1, 1, 1, 1] and all(type(value) is int for value in epochs),
              "canonical epoch evidence")
    else:
        check("canonical_epochs" not in sample, "unexpected canonical epoch evidence")
        check(sample["reader"] == "cli_logs" and "projected_tail_items" not in sample
              and "budget_probe" not in sample, "logs required")
    points = sample["points"]
    stages = (*STAGES, "followup")
    check(set(points) == set(stages), "stage coverage")
    counters = (*IO, "cpu_ticks", "hwm_kib")
    prev = dict.fromkeys((*counters, "ns"), 0)
    metrics = {}
    for stage in stages:
        point = points[stage]
        check(set(point) == {*counters, "ns", "rss_kib"}
              and all(type(v) is int and v >= 0 for v in point.values()), "invalid measurement")
        check(0 < point["rss_kib"] <= point["hwm_kib"] and point["syscr"] > 0 and point["rchar"] > 0,
              "missing process metrics")
        check(all(point[key] >= prev[key] for key in counters), "decreasing counters")
        elapsed = point["ns"] - prev["ns"]
        check(0 < elapsed <= (30 if stage == "followup" else 10) * 10**9, "nonpositive time or timeout")
        # Preserve exact ns, including fractional order statistics, through budget().
        metrics[stage + "_ms"] = Fraction(elapsed, 1_000_000)
        for key in (*IO, "cpu_ticks"):
            metrics[f"{stage}_delta_{key}"] = point[key] - prev[key]
        for key in FLOORS:
            metrics[f"{stage}_{key}"] = point[key]
        prev = point
    for stage in ("list", "tail"):
        metrics[f"to_{stage}_ms"] = Fraction(points[stage]["ns"], 1_000_000)
    return metrics


def describe(values):
    check(len(values) == PAIRS, "wrong group size")
    ordered = sorted(values)
    mid = median(ordered)
    q1, _, q3 = quantiles(ordered, method="inclusive")
    return dict(n=len(values), median=mid, p95=ordered[ceil(.95 * len(values)) - 1],
                min=ordered[0], max=ordered[-1], iqr=q3 - q1,
                mad=median([abs(value - mid) for value in values]))


def budget(name, a, b):
    errors = []
    if name in TIMES:
        for arm, row in (("A", a), ("B", b)):
            if (row["iqr"] > max(Fraction(60, 100) * row["median"], 5)
                    or row["p95"] - row["median"] > max(Fraction(150, 100) * row["median"], 25)):
                errors.append(f"{arm} unstable time")
        bounds = {"median": (Fraction(20, 100), 2), "p95": (Fraction(35, 100), 10)}
    elif name in TOTALS:
        key = TOTALS[name]
        floor = FLOORS[key]
        for arm, row in (("A", a), ("B", b)):
            if key in ("hwm_kib", "rchar") and row["iqr"] > max(.2 * row["median"], floor):
                errors.append(f"{arm} unstable resources")
        bounds = {"median": (.1, floor), "p95": (.1, floor)}
    else:
        return errors  # profiler-only counters and out-of-window follow-up
    for field, (fraction, floor) in bounds.items():
        if b[field] > a[field] + max(a[field] * fraction, floor):
            errors.append(f"{field} regression")
    return errors


def summarize_metric(name, a, b):
    left, right = describe(a), describe(b)
    problems = budget(name, left, right)
    deltas = [after - before for before, after in zip(a, b, strict=True)]
    change = median(deltas)
    # JSON uses numeric milliseconds. Convert only after testing the exact limits.
    if name.endswith("_ms"):
        for stats in (left, right):
            for key in stats.keys() - {"n"}:
                stats[key] = float(stats[key])
        change = float(change)
    return dict(A=left, B=right, paired_median_delta=change,
                lower_pairs=sum(delta < 0 for delta in deltas)), problems


def analyze(samples):
    check(len(samples) == 200, "expected five workloads × 20 pairs")
    groups = {case: {"A": [], "B": []} for case in HASHES}
    seen = set()
    for sample, expected in zip(samples, schedule(), strict=True):
        check(type(sample["pair"]) is int and (sample["pair"], sample["case"], sample["arm"]) == expected,
              "missing or reordered sample")
        check("diagnostic_sha256" not in sample, "diagnostic sample in formal schedule")
        key = tuple(sample["points"][stage]["ns"] for stage in STAGES)
        check(key not in seen, "reused sample")
        seen.add(key)
        groups[sample["case"]][sample["arm"]].append(validate(sample))
    summary, violations = {}, []
    for case, group in groups.items():
        summary[case] = {}
        for name in group["A"][0]:
            a, b = [[metrics[name] for metrics in group[arm]] for arm in "AB"]
            summary[case][name], problems = summarize_metric(name, a, b)
            violations.extend(f"{case} {name}: {problem}" for problem in problems)
    return summary, violations
