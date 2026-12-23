#!/usr/bin/env python3
"""Run the offline oracles, then account for real RPCs across two owned boots."""

import asyncio
from contextlib import closing
from dataclasses import asdict, replace
from http.client import HTTPConnection
import json
from pathlib import Path
import signal
import sys
import tempfile
import time
import unittest

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from accounting import Bridge, Counters, Sample, windows
from artifact_pin.pin import pinned_cli
from benchlib.real import PaseoSession, REPLIES
from contract import (HEALTH_TOTALS, ContractError, check_load, check_reset, check_window,
                      fields, require, uint, unique_object)
from metrics_contract.verify import daemon, interrupt
import test_accounting

# Signed project changes. Each batch also lists projects and sends one control RPC.
# The second boot starts by reading back the two projects left by the first.
BATCHES = ((1, 0, 1), (0, 5, -2, -5))
INSTANCE = "local"


def health(probe):
    # /health carries only the health subset of /diagnostics, not runtime counters.
    require(probe.child.poll() is None, "daemon_exited")
    with closing(HTTPConnection("127.0.0.1", probe.port, timeout=4)) as conn:
        conn.request("GET", "/health", headers={"Authorization": "Bearer " + probe.token})
        with conn.getresponse() as response:
            body = response.read(4097)
            require(response.status == 200 and len(body) <= 4096
                    and response.getheader("Content-Length") == str(len(body))
                    and response.getheader("Content-Type") == "application/json"
                    and response.getheader("Cache-Control") == "no-store"
                    and probe.token.encode() not in body, "health_response")
    doc = json.loads(body, object_pairs_hook=unique_object)
    fields(doc, "schemaVersion", "phase", "activeSessions", "activeConnections", *HEALTH_TOTALS)
    require(uint(doc["schemaVersion"]) == 1 and doc["phase"] == "ready"
            and uint(doc["activeSessions"]) == 0 and 1 <= uint(doc["activeConnections"]) <= 2,
            "health_idle")
    return tuple(uint(doc[key]) for key in HEALTH_TOTALS)


def capture(probe, generation, storage, requests):
    before = probe.diagnostics()
    totals = health(probe)
    prom = probe.metrics()
    at_ns = time.monotonic_ns()
    after = probe.diagnostics()
    check_window(before, prom, after)
    require(all(a <= m <= b for a, m, b in zip(before.health_totals, totals, after.health_totals,
                                               strict=True)), "health_bracket")
    for snap in (before, prom, after):
        check_load(snap, 0, requests, storage)
        require(snap.histograms == prom.histograms, "histogram_mismatch")
    return Sample(INSTANCE, generation, at_ns, Counters.from_snapshot(prom)), prom


async def batch(probe, root, projects, change):
    endpoint = f"ws://127.0.0.1:{probe.port}/ws"
    client = await PaseoSession.connect(endpoint, probe.token)
    try:
        for _ in range(abs(change)):
            if change > 0:
                path = tempfile.mkdtemp(prefix="project-", dir=root)
                reply = await client.request({"type": "project.add.request", "cwd": path})
                row = reply["project"]
                key = row["projectId"]
                require(key and key not in projects and row["projectRootPath"] == path, "project_add")
                projects[key] = path
            else:
                key = next(iter(projects))
                reply = await client.request({"type": "project.remove.request", "projectId": key})
                require(reply["accepted"] is True and reply["projectId"] == key, "project_remove")
                del projects[key]
        rows = (await client.request({"type": "project.list.request"}))["projects"]
        require(len(rows) == len(projects) and
                {r["projectId"]: r["projectRootPath"] for r in rows} == projects, "project_inventory")
        control = await client.request({"type": "daemon.clients.list.request", "observe": False,
                                        "includeInternal": True})
        require(sum(r["socketCount"] for r in control["sessions"]) == 1, "control_rpc")
    finally:
        await client.close()

    # Wait for both WS guards to drop. Only the HTTP probe itself remains.
    async with asyncio.timeout(5):
        while True:
            gauges = probe.diagnostics().gauges
            if gauges["activeSessions"] == gauges["queueDepth"] == 0 and gauges["activeConnections"] == 1:
                break
            await asyncio.sleep(0.02)


async def collect(binary, root):
    home = root / "home"
    home.mkdir(mode=0o700)
    projects, boots = {}, []
    previous = None
    for generation, changes in enumerate(BATCHES, 1):
        with daemon(binary, home) as probe:
            async with asyncio.timeout(20):
                first, fresh = capture(probe, generation, 0, 0)
                if previous is not None:
                    check_reset(previous, fresh)
                samples = [first]
                storage = 0
                for controls, change in enumerate(changes, 1):
                    await batch(probe, root, projects, change)
                    storage += abs(change) + 1
                    sample, previous = capture(probe, generation, storage, storage + controls)
                    samples.append(sample)
                boots.append(samples)
    require(not projects, "project_cleanup")
    return boots


def storage_steps(window):
    return [None if d is None else d.storage for d in window.deltas]


def verify_live(boots):
    samples = [s for boot in boots for s in boot]
    complete = windows(samples)
    rows = []
    for generation, changes in enumerate(BATCHES, 1):
        w = complete[INSTANCE, generation]
        require(w.deltas[0] is None and not w.bridges and w.total == w.samples[-1].counters,
                "boot_baseline")
        for delta, change in zip(w.deltas[1:], changes, strict=True):
            expected = abs(change) + 1
            require(delta is not None and delta.storage == expected
                    and delta.requests.count == expected + 1 and delta.stream_first_byte.count == 0,
                    "batch_delta")
        rows.append({"boot": generation, "storage_steps": storage_steps(w), "total": asdict(w.total)})
    return rows, complete


def replay(boots, complete):
    old, new = boots
    samples = old + new
    require(windows([*reversed(samples), *samples]) == complete, "duplicate_replay")

    # Drop the first batch's scrape. Both sub-intervals are unknown, but their
    # combined change from a measured zero baseline is independently known.
    gap = windows([old[0], replace(old[1], counters=None), *old[2:]])[INSTANCE, 1]
    require(gap.deltas[:3] == (None, None, None) and gap.deltas[3:] == complete[INSTANCE, 1].deltas[3:]
            and gap.bridges == (Bridge(old[0].at_ns, old[2].at_ns, old[2].counters),)
            and gap.total == complete[INSTANCE, 1].total, "gap_replay")

    # Hide early scrapes: the first visible post-restart counters now exceed
    # the old final values. No subtraction across that boundary, in either case.
    baseline = new[2].counters
    require(baseline.storage > old[-1].counters.storage
            and baseline.requests.count > old[-1].counters.requests.count, "larger_baseline")
    late = windows(old + new[2:])[INSTANCE, 2]
    require(late.deltas == (None, *complete[INSTANCE, 2].deltas[3:])
            and late.total.storage == 9 and late.total.requests.count == 11, "late_replay")
    missing = [replace(s, counters=None) for s in new[:2]]
    partial = windows(old + missing + new[2:])[INSTANCE, 2]
    require(partial.total is None and not partial.bridges and partial.deltas == (None, None, *late.deltas),
            "unknown_prefix")

    # Deliberate corruption of one in-memory reading, never of daemon state.
    bad = replace(old[2], counters=replace(old[2].counters, storage=old[1].counters.storage - 1))
    try:
        windows([*old[:2], bad, *old[3:]])
    except ContractError as exc:
        require(exc.args == ("storage_regression",), "wrong_rejection")
    else:
        raise ContractError("accepted_regression")
    return {"duplicates_unchanged": True, "same_boot_regression_rejected": True,
            "gap_storage_steps": storage_steps(gap), "gap_span_storage": gap.bridges[0].delta.storage,
            "old_end": old[-1].counters.storage, "new_first_visible": baseline.storage,
            "late_storage_steps": storage_steps(late), "late_visible_storage": late.total.storage,
            "missing_prefix_storage_total": partial.total}


def main():
    summary = {"ok": False}
    phase = "arguments"
    try:
        require(len(sys.argv) == 2, "binary_argument")
        signal.signal(signal.SIGTERM, interrupt)
        phase = "offline"
        tests = unittest.defaultTestLoader.loadTestsFromModule(test_accounting)
        result = tests.run(unittest.TestResult())
        require(result.testsRun and result.wasSuccessful() and not result.skipped, "offline_tests")
        summary["offline_tests"] = result.testsRun
        # Extend only this verifier's local WS response table.
        REPLIES.update({"project.add.request": "project.add.response",
                        "project.remove.request": "project.remove.response"})
        phase = "pin_cli"
        with pinned_cli(sys.argv[1], parent=HERE) as cli, tempfile.TemporaryDirectory(dir=HERE) as tmp:
            summary["cli_sha256"] = cli.sha256
            phase = "live_capture"
            boots = asyncio.run(collect(cli.path, Path(tmp)))
            phase = "cleanup"
        phase = "live_accounting"
        summary["live"], complete = verify_live(boots)
        phase = "replay"
        summary["replay"] = replay(boots, complete)
        summary["ok"] = True
    except (Exception, KeyboardInterrupt) as exc:
        # ContractError contains constant check names only. Never print other
        # exception messages: they may contain paths or parts of a response.
        summary["failed_phase"] = phase
        summary["failed_check"] = str(exc) if isinstance(exc, ContractError) else type(exc).__name__
    print(json.dumps(summary, sort_keys=True))
    return 0 if summary["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
