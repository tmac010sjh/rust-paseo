#!/usr/bin/env python3
"""Run the synthetic timeline oracles and replay real authenticated gauge samples."""

from http.client import RemoteDisconnected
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
sys.path.insert(0, str(HERE.parent / "metrics_contract"))
from artifact_pin.pin import pinned_cli
from contract import ContractError, require
from metrics_contract.verify import daemon, interrupt
from replay import ALERTS, BACKLOG, LOOKBACK, RSS, SECOND, Scrape, parse_rules, replay
import test_replay


def collect(binary, home):
    events = []
    for generation in (1, 2):
        # Owned foreground child, isolated environment, ephemeral loopback port.
        with daemon(binary, home) as probe:
            for _ in range(3):
                gauges = probe.metrics().gauges
                at_ns = time.monotonic_ns()
                require(gauges["activeProviderProcesses"] == 0, "unexpected_provider")
                require(gauges["rssBytes"] is not None and gauges["rssBytes"] > 0, "live_rss")
                events.append(Scrape(at_ns, "local", "daemon", generation,
                                     gauges["queueDepth"], gauges["rssBytes"]))
        # Collector marker after confirmed shutdown, NOT a /metrics response.
        events.append(Scrape(time.monotonic_ns(), "local", "daemon", generation))
    return events


def live_trace(rules, events):
    ticks = [event.at_ns for event in events]
    traces = replay(rules, events, ticks)
    require(ticks[-1] - ticks[0] < min(rule.hold_ns for rule in rules), "short_capture")
    rows = []
    for event, queue, rss in zip(events, traces["local", BACKLOG], traces["local", RSS], strict=True):
        # No clock acceleration. Even a host already above the RSS threshold
        # can only reach pending during this short, single-instance capture.
        for point, raw, threshold in ((queue, event.queue, 16), (rss, event.rss, 35 * 1024 * 1024)):
            expected = "pending" if raw is not None and raw > threshold else "inactive"
            require(point.at_ns == event.at_ns and point.maximum == raw
                    and point.state == expected and not point.resolved, "live_replay")
        rows.append({"offset_ns": event.at_ns - ticks[0], "boot": event.generation,
                     "event": "shutdown_marker" if event.queue is None else "scrape",
                     "queue": queue.maximum, "rss_bytes": rss.maximum,
                     "queue_state": queue.state, "rss_state": rss.state})
    return rows


def main():
    summary = {"ok": False, "evaluation": "offline_replay_not_prometheus"}
    phase = "arguments"
    try:
        require(len(sys.argv) == 2, "binary_argument")
        source = Path(sys.argv[1])
        phase = "rules"
        rules = parse_rules(ALERTS.read_text())
        summary["rules"] = {rule.name: {"strict_gt": rule.threshold, "for_seconds": rule.hold_ns // SECOND}
                            for rule in rules}
        summary["lookback_seconds"] = LOOKBACK // SECOND
        phase = "offline_checks"
        tests = unittest.defaultTestLoader.loadTestsFromModule(test_replay)
        result = tests.run(unittest.TestResult())
        require(result.testsRun and result.wasSuccessful() and not result.skipped, "timeline_checks")
        summary["offline_tests"] = result.testsRun

        signal.signal(signal.SIGTERM, interrupt)
        phase = "pin_cli"
        with pinned_cli(source, parent=HERE) as cli, tempfile.TemporaryDirectory(dir=HERE) as tmp:
            summary["cli_sha256"] = cli.sha256
            phase = "isolated_daemon"
            events = collect(cli.path, Path(tmp))
            phase = "cleanup"
        phase = "live_sample_replay"
        summary["live_sample_replay"] = live_trace(rules, events)
        summary["ok"] = True
    except (Exception, KeyboardInterrupt) as exc:
        # Only constant check names, never process output, credentials or paths.
        summary["failed_phase"] = phase
        if isinstance(exc, RemoteDisconnected):
            summary["failed_check"] = "metrics_disconnected"
        elif isinstance(exc, ContractError):
            summary["failed_check"] = str(exc)
        else:
            summary["failed_check"] = type(exc).__name__
    print(json.dumps(summary, sort_keys=True))
    return 0 if summary["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
