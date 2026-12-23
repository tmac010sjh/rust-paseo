#!/usr/bin/env python3
"""Collect two owned daemon generations and replay their scrapes in memory."""

import asyncio
import json
from pathlib import Path
import signal
import sys
import tempfile
import time
import unittest

from window import QUEUE_LIMIT, Sample, windows
from contract import STORAGE, check_load, check_reset, require

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from benchlib.real import PaseoSession
from metrics_contract.verify import daemon, interrupt

REQUESTS = "request_duration_milliseconds_count"
STREAM = "stream_first_byte_duration_milliseconds_count"
INSTANCE = "local"
MAX_GAP_NS = 40_000_000
# Storage RPCs per interval. Also send one non-storage RPC in each interval.
BATCHES = ((1, 2, 1, 2), (3, 1, 2, 2))


async def collect(probe, generation, batches, previous):
    # Probe.metrics uses metrics_contract.parse_prometheus on the authenticated
    # /metrics body. Timestamp the actual scrapes, not the intended schedule.
    def scrape():
        snapshot = probe.metrics()
        return Sample(INSTANCE, generation, time.monotonic_ns(), snapshot)

    first = scrape()
    if previous is None:
        check_load(first.snapshot, 0, 0, 0)
    else:
        check_reset(previous.snapshot, first.snapshot)
    samples = [first]
    session = await PaseoSession.connect(f"ws://127.0.0.1:{probe.port}/ws", probe.token)
    try:
        storage = 0
        for step, count in enumerate(batches, 1):
            for _ in range(count):
                reply = await session.request({"type": "project.list.request"})
                require(reply.get("projects") == [], "project_list")
            storage += count
            reply = await session.request({"type": "daemon.clients.list.request", "observe": False,
                                           "includeInternal": True})
            require(len(reply["sessions"]) == 1, "client_list")
            await asyncio.sleep(0.025)
            point = scrape()
            # An active WS session need not satisfy check_load's idle queue check.
            snap = point.snapshot
            require(snap.gauges["activeSessions"] == 1 and snap.storage == storage
                    and snap.histograms["requests"].count == storage + step, "rpc_counters")
            samples.append(point)
    finally:
        await session.close()
    return samples


def replay(boots):
    def analyze(points):
        return windows(points, max_gap_ns=MAX_GAP_NS)

    points = boots[0] + boots[1]
    clean = analyze(points)
    require(set(clean) == {(INSTANCE, 1), (INSTANCE, 2)}, "generation_split")
    require(analyze(points + points) == clean, "duplicates")
    require(analyze(reversed(points)) == clean, "out_of_order")

    # Drop every other interior scrape. Duplicating and reversing that *same*
    # sparse series must still give the exact sparse result, including gaps.
    sparse = boots[0][::2] + boots[1][::2]
    missing = analyze(sparse)
    require(analyze([*reversed(sparse), *sparse]) == missing, "mixed_replay")
    # Hide both sides of the reset, including the new generation's zero point.
    trimmed = analyze(boots[0][:-1] + boots[1][1:])
    rows = []
    peak_checks = increases = 0
    for generation, batches in enumerate(BATCHES, 1):
        key = INSTANCE, generation
        full, fewer, cut = clean[key], missing[key], trimmed[key]
        require(full.samples == len(batches) + 1 and full.delta[STORAGE] == sum(batches)
                and full.delta[REQUESTS] == sum(batches) + len(batches)
                and full.delta[STREAM] == 0 and full.queue_over_ns == 0, "live_totals")
        require(fewer.samples < full.samples and fewer.gap_ns > 0
                and fewer.delta == full.delta and fewer.mean_per_second == full.mean_per_second,
                "missing_scrapes")
        lost = batches[-1] if generation == 1 else batches[0]
        require(cut.delta[STORAGE] == full.delta[STORAGE] - lost
                and cut.delta[REQUESTS] == full.delta[REQUESTS] - lost - 1, "missing_reset")
        for variant in (fewer, cut):
            require(variant.peak_per_second.keys() == full.delta.keys(), "missing_rates")
            for name, peak in variant.peak_per_second.items():
                peak_checks += 1
                increases += peak > full.peak_per_second[name]
        rows.append({
            "generation": generation, "samples": full.samples, "span_ms": full.span_ns / 1e6,
            "storage_delta": full.delta[STORAGE], "requests_delta": full.delta[REQUESTS],
            "stream_first_byte_delta": full.delta[STREAM],
            "requests_per_s": round(full.mean_per_second[REQUESTS], 3),
            "peak_requests_per_s": round(full.peak_per_second[REQUESTS], 3),
            "sparse_peak_requests_per_s": round(fewer.peak_per_second[REQUESTS], 3),
            "sparse_samples": fewer.samples, "sparse_gap_ms": fewer.gap_ns / 1e6,
            "queue_over_ms": full.queue_over_ns / 1e6,
            "longest_over_ms": full.longest_over_ns / 1e6, "gap_ms": full.gap_ns / 1e6,
        })
    require(increases == 0, "rate_spike")
    return {"windows": rows, "queue_limit": QUEUE_LIMIT, "max_gap_ms": MAX_GAP_NS / 1e6,
            "replay": {"duplicates_equal": True, "out_of_order_equal": True,
                       "mixed_equal_sparse": True, "missing_reset_isolated": True,
                       "peak_increases": increases, "peak_checks": peak_checks}}


def main():
    summary = {"ok": False, "daemon_starts": 0}
    phase = "arguments"
    try:
        require(len(sys.argv) == 2, "binary_argument")
        binary = Path(sys.argv[1]).resolve(strict=True)
        phase = "offline"
        import test_window
        tests = unittest.defaultTestLoader.loadTestsFromModule(test_window)
        result = tests.run(unittest.TestResult())
        require(result.testsRun and result.wasSuccessful() and not result.skipped, "offline_checks")
        summary["offline_tests"] = result.testsRun

        signal.signal(signal.SIGTERM, interrupt)
        boots = []
        with tempfile.TemporaryDirectory(dir=HERE) as tmp:
            for generation, batches in enumerate(BATCHES, 1):
                phase = "startup"
                with daemon(binary, Path(tmp)) as probe:
                    summary["daemon_starts"] += 1
                    phase = "capture" if not boots else "restart_capture"
                    previous = boots[-1][-1] if boots else None
                    boots.append(asyncio.run(collect(probe, generation, batches, previous)))
                    phase = "shutdown"
        phase = "replay"
        summary.update(replay(boots))
        summary.update(ok=True, restart_reset=True)
    except (Exception, KeyboardInterrupt):
        # Never serialize exceptions, labels, snapshots, process output or endpoints.
        summary["failed_phase"] = phase
    print(json.dumps(summary, sort_keys=True))
    return 0 if summary["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
