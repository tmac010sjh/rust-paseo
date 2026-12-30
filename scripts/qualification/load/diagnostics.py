"""Bounded local diagnostics from one run. No qualification decisions here."""
from __future__ import annotations

import math

from checks import FROZEN, OPERATIONS, completion_samples, count, mapping, number
from bench_audit_stream_integrity import CODES, codes, valid_samples


def ws_timings(requests):
    """Pair scheduled and service times at the same successful completion."""
    for key in ("persistent", *(f"persistent.{op}" for op in OPERATIONS)):
        bucket = mapping(requests.get(key))
        if (not count(bucket.get("succeeded")) or "latency_samples_ms" not in bucket
                or "service_samples_ms" not in bucket or not valid_samples(bucket)):
            return None
    samples = completion_samples(requests, "persistent")
    if not samples or not samples["persistent"]:
        return None
    all_ws = samples.pop("persistent")

    def timing(index, pair):
        latency, service = pair
        return {"success_ordinal": index, "latency_ms": latency,
                "before_dispatch_ms": latency - service, "after_dispatch_ms": service}

    first = None
    slow = 0
    # benchlib appends successes in completion order. There is no event time
    # or sample for errors or timeouts. A timing pair can occur in several ops.
    for index, pair in enumerate(all_ws, 1):
        if pair[0] >= 50:
            slow += 1
            if first is None:
                matches = [op for op in OPERATIONS if pair in samples[f"persistent.{op}"]]
                first = dict(timing(index, pair), operation=matches[0] if len(matches) == 1 else None)
    tails = {}
    for name, pairs in samples.items():
        ordered = sorted(enumerate(pairs, 1), key=lambda item: item[1][0])
        rank = math.ceil(.99 * len(ordered))
        tails[name] = timing(*ordered[rank - 1]) if rank else None
    return {"at_or_above_50ms": slow, "first_at_or_above_50ms": first, "p99_by_operation": tails}


def stream_details(report):
    """Retain bad subscriptions separately from the periodic source snapshots."""
    diag = mapping(report.get("stream_diagnostics"))
    subscriptions = mapping(diag.get("by_subscription"))
    agents = mapping(diag.get("by_agent"))
    measured = mapping(mapping(report.get("streams")).get("by_connection"))
    failures = mapping(report.get("benchmark_target")).get("provider_source_failures")
    minimum = math.floor(FROZEN["duration"] * FROZEN["stream_hz"] * .9)
    if not subscriptions and not agents:
        return None
    # A stalled reader and a stalled source can both produce a short stream.
    # Keep the other readers of the *same* Agent, including healthy ones.
    tails = {str(i): {} for i in range(FROZEN["agents"])}
    problems = {}
    for index in map(str, range(FROZEN["connections"])):
        sub, n = mapping(subscriptions.get(index)), measured.get(index)
        expected = int(index) % FROZEN["agents"]
        matched = count(sub.get("agent")) and sub["agent"] == expected
        last = sub.get("last_seq")
        last = last if matched and count(last) and last > 0 else None
        tails[str(expected)][index] = last
        errors = sub.get("error_codes")
        startup = number(sub.get("first_event_after_ms"))
        if (count(n) and n >= minimum and errors == {} and sub.get("first_seq") == 1
                and startup is not None and 0 <= startup <= FROZEN["timeout"] * 1000
                and count(sub.get("events")) and last == sub["events"] > n):
            continue
        problems[index] = {
            **{k: sub[k] if count(sub.get(k)) else None for k in ("agent", "first_seq", "last_seq", "events")},
            "first_event_after_ms": startup,
            "measurement_events": n if count(n) else None,
            "last_seq_earliest_emit_s_since_epoch": (last - 1) / FROZEN["stream_hz"] if last else None,
            "error_codes": codes(errors) if isinstance(errors, dict) else None,
        }
    sources = {}
    for index in map(str, range(FROZEN["agents"])):
        source = mapping(mapping(agents.get(index)).get("source"))
        error = mapping(failures).get(index)
        sources[index] = {
            "reader_last_seq": tails[index],
            "monitor_failure": index in failures if isinstance(failures, dict) else None,
            "monitor_error_code": error if isinstance(error, str) and error in CODES else None,
            "final_healthy": source["healthy"] if type(source.get("healthy")) is bool else None,
            "emitted": source["emitted"] if count(source.get("emitted")) else None,
            "state_age_ms": number(source.get("state_age_ms")),
        }
    return {"subscription_problems": problems, "sources": sources}
