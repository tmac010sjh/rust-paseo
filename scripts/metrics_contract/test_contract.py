"""Offline contract mutations. Run directly, or via verify.py before live checks."""

import json
import os
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import yaml

from contract import (ContractError, Histogram, check_load, check_reset, check_window,
                      parse_diagnostics, parse_prometheus)


def example():
    bounds = [1, 5, 10, 25, 50, 100, 250, 1000]
    return {
        "health": {"schemaVersion": 1, "phase": "ready", "uptimeMs": 42, "activeSessions": 1,
                   "activeConnections": 2, "recoveredSessions": 0, "gcRemoved": 0, "logDropped": 0},
        "process": {"rssBytes": 16384, "openFileDescriptors": 12},
        "runtime": {
            "activeProviderProcesses": 0, "queueDepth": 0, "storageOperations": 3,
            "requests": {"boundsMs": bounds, "buckets": [1, 0, 2, 0, 0, 0, 0, 0, 1],
                         "count": 4, "sumMs": 1014},
            "streamFirstByte": {"boundsMs": bounds, "buckets": [0, 1, 0, 0, 0, 0, 2, 0, 0],
                                "count": 3, "sumMs": 305},
        },
    }


def exposition(vectors=None):
    # Deliberately separate cumulative golden vectors, including an overflow sample.
    lines = []
    for suffix, value in [("active_sessions", 1), ("active_connections", 2),
                          ("active_provider_processes", 0), ("queue_depth", 0),
                          ("storage_operations_total", 3), ("process_rss_bytes", 8192)]:
        name = "paseo_daemon_" + suffix
        kind = "counter" if suffix.endswith("_total") else "gauge"
        lines.extend([f"# HELP {name} Example.", f"# TYPE {name} {kind}", f"{name} {value}"])
    if vectors is None:
        vectors = [("request", [1, 1, 3, 3, 3, 3, 3, 3, 4], 4, 1014),
                   ("stream_first_byte", [0, 1, 1, 1, 1, 1, 3, 3, 3], 3, 305)]
    for stem, cumulative, count, total in vectors:
        name = f"paseo_daemon_{stem}_duration_milliseconds"
        lines.extend([f"# HELP {name} Example.", f"# TYPE {name} histogram"])
        for le, n in zip([1, 5, 10, 25, 50, 100, 250, 1000, "+Inf"], cumulative, strict=True):
            lines.append(f'{name}_bucket{{le="{le}"}} {n}')
        lines.extend([f"{name}_count {count}", f"{name}_sum {total}"])
    return "\n".join(lines) + "\n"


def diagnostics():
    doc = example()
    doc["process"]["openFileDescriptors"] = None
    return parse_diagnostics(json.dumps(doc))


class ContractTests(unittest.TestCase):
    def test_pid_publication_alone_does_not_prove_foreground_readiness(self):
        from verify import ready

        with tempfile.TemporaryDirectory() as folder:
            home = Path(folder)
            record = {"pid": 314, "listen": "127.0.0.1:12345"}
            (home / "paseo.pid").write_text(json.dumps(record))
            key = home / "local-credential"
            key.touch(mode=0o600)
            key.write_text("a" * 43)
            started = dict(record, action="started", home=folder)
            for change in (None, {}, {"action": "already_running"}, {"pid": 315},
                           {"home": folder + "2"}, {"listen": "127.0.0.1:12346"}):
                read, write = os.pipe()
                with os.fdopen(read, "rb") as output:
                    with os.fdopen(write, "w") as writer:
                        if change is not None:
                            print(json.dumps(started | change, indent=2), file=writer)
                    child = SimpleNamespace(pid=314, poll=lambda: None, stdout=output)
                    if change == {}:
                        self.assertEqual(ready(child, home).port, 12345)
                    else:
                        with self.assertRaises(ContractError):
                            ready(child, home)

    def test_both_histograms_and_optional_process(self):
        d, m = diagnostics(), parse_prometheus(exposition())
        check_window(d, m, d)
        self.assertEqual(d.histograms, m.histograms)
        available = parse_diagnostics(json.dumps(example()))
        check_window(d, m, available)
        with self.assertRaises(ContractError):
            check_window(available, m, available)

    def test_all_bin_edges_and_valid_but_mismatched_expositions(self):
        doc = example()
        doc["process"]["openFileDescriptors"] = None
        bounds = doc["runtime"]["requests"]["boundsMs"]
        # Independently count observations in each interval and under each ceiling.
        edges = [0, *(ms for bound in bounds for ms in (bound, bound + 1))]
        vectors = []
        for key, name, samples in [("requests", "request", edges),
                                   ("streamFirstByte", "stream_first_byte", edges + bounds)]:
            bins = [sum(lo < ms <= hi for ms in samples)
                    for lo, hi in zip([-1, *bounds], [*bounds, 1001], strict=True)]
            doc["runtime"][key].update(buckets=bins, count=len(samples), sumMs=sum(samples))
            cumulative = [sum(ms <= limit for ms in samples) for limit in bounds] + [len(samples)]
            vectors.append((name, cumulative, len(samples), sum(samples)))
        d = parse_diagnostics(json.dumps(doc))
        check_window(d, parse_prometheus(exposition(vectors)), d)
        # Move one observation across each finite ceiling. Neither totals nor sums
        # change; the text is still internally valid, but disagrees with JSON.
        for _, cumulative, _, _ in vectors:
            for i in range(len(bounds)):
                cumulative[i] += 1
                m = parse_prometheus(exposition(vectors))
                with self.assertRaises(ContractError):
                    check_window(d, m, d)
                cumulative[i] -= 1

    def test_resource_drift_in_both_directions_is_bounded(self):
        d = parse_diagnostics(json.dumps(example()))
        m = parse_prometheus(exposition())
        mb = 1024 * 1024
        before = replace(d, gauges=d.gauges | {"rssBytes": 16 * mb, "openFileDescriptors": 16})
        after = replace(d, gauges=d.gauges | {"rssBytes": 18 * mb, "openFileDescriptors": 12})

        def sample(rss, fds):
            return replace(m, gauges=m.gauges | {"rssBytes": rss, "openFileDescriptors": fds})

        check_window(before, sample(8 * mb, 24), after)
        check_window(before, sample(26 * mb, 4), after)
        for bad in (sample(27 * mb, 16), sample(7 * mb, 16), sample(16 * mb, 25),
                    sample(16 * mb, 3), sample(16, 16 * mb)):
            with self.assertRaises(ContractError):
                check_window(before, bad, after)
        with self.assertRaises(ContractError):
            check_window(diagnostics(), sample(8192, 12), diagnostics())

    def test_bad_json_fields_and_numbers(self):
        text = json.dumps(example())
        for old, new in [('{"health":', '{"id": 1, "health":'), ('"phase":', '"phase": null, "phase":'),
                         ('"schemaVersion": 1', '"schemaVersion": true'), ('"ready"', '"starting"'),
                         ('"rssBytes": 16384', '"rssBytes": 0.5'), ('"storageOperations": 3', '"storageOperations": -1'),
                         ('"sumMs": 305', '"sumMs": 18446744073709551616'), ('"count": 3', '"count": 4'),
                         ('[1, 5, 10', '[true, 5, 10'), ('[1, 5, 10', '[1, 6, 10'),
                         ('[1, 0, 2', '[1, 2'), ('[1, 0, 2', '[1, false, 2')]:
            with self.subTest(mutation=new), self.assertRaises(ContractError):
                parse_diagnostics(text.replace(old, new, 1))

    def test_bad_families_types_labels_and_cumulative_counts(self):
        text = exposition()
        for old, new in [("# HELP", "# TYPE"), (" counter", " gauge"), (" histogram", " gauge"),
                         ("active_sessions 1", 'active_sessions{session="x"} 1'),
                         ('le="10"', 'le="10",provider="x"'), ('le="10"', 'le="5"'),
                         ('le="25"} 3', 'le="25"} 2'), ('le="+Inf"} 4', 'le="+Inf"} 5'),
                         ("_count 4", "_count 3"), ("_sum 305", "_sum NaN"), ("_sum 305", "_sum -1"),
                         ("_depth 0", "_depth 0\npaseo_daemon_queue_depth 0")]:
            with self.subTest(mutation=new), self.assertRaises(ContractError):
                parse_prometheus(text.replace(old, new, 1))
        for bad in (text + text, text[text.index("# HELP", 1):], text.rstrip()):
            with self.assertRaises(ContractError):
                parse_prometheus(bad)

    def test_bracketed_drift_and_no_bucket_migration(self):
        d, m = diagnostics(), parse_prometheus(exposition())
        later = replace(d, storage=5, gauges=d.gauges | {"activeConnections": 3},
                        histograms=d.histograms | {"requests": Histogram((2, 0, 2, 0, 0, 0, 0, 0, 1), 5, 1015)})
        check_window(d, replace(m, storage=4), later)
        # Cumulative counts are all >= the baseline, but one disjoint bin lost a sample.
        moved = Histogram((2, 0, 1, 0, 0, 0, 0, 0, 1), 4, 1014)
        for bad in [replace(m, storage=2), replace(m, storage=6),
                    replace(m, gauges=m.gauges | {"activeConnections": 4}),
                    replace(m, gauges=m.gauges | {"queueDepth": 1}),
                    replace(m, histograms=m.histograms | {"requests": moved}),
                    replace(m, histograms=m.histograms | {
                        "streamFirstByte": replace(m.histograms["streamFirstByte"], sum_ms=306)})]:
            with self.assertRaises(ContractError):
                check_window(d, bad, later)
        with self.assertRaises(ContractError):
            check_window(later, m, d)

    def test_inflight_sum_is_not_a_settled_sum(self):
        d, m = diagnostics(), parse_prometheus(exposition())
        # One 6ms observation has published its bucket, but not its sum yet.
        bins = (0, 0, 1, 0, 0, 0, 0, 0, 0)
        empty = Histogram((0,) * 9, 0, 0)
        pending = Histogram(bins, 1, 0)
        complete = Histogram(bins, 1, 6)

        def at(snap, hist):
            return replace(snap, histograms={"requests": hist, "streamFirstByte": empty})

        check_window(at(d, empty), at(m, pending), at(d, complete))
        check_load(at(d, complete), 1, 1, 3)
        for impossible in (pending, replace(complete, sum_ms=11)):
            with self.assertRaises(ContractError):
                check_load(at(d, impossible), 1, 1, 3)
        with self.assertRaises(ContractError):
            check_window(d, m, replace(d, health_totals=(41, 0, 0, 0)))

    def test_restart_requires_activity_then_empty_state(self):
        old = diagnostics()
        empty = Histogram((0,) * 9, 0, 0)
        new = replace(old, storage=0, gauges=old.gauges | {"activeSessions": 0, "activeConnections": 1},
                      histograms={"requests": empty, "streamFirstByte": empty})
        check_reset(old, new)
        for prev, bad in [(new, new), (old, replace(new, storage=1)),
                          (old, replace(new, histograms=old.histograms)),
                          (old, replace(new, histograms=new.histograms | {"requests": replace(empty, sum_ms=1)}))]:
            with self.assertRaises(ContractError):
                check_reset(prev, bad)
        fast = Histogram((1,) + (0,) * 8, 1, 0)
        check_load(replace(new, histograms=new.histograms | {"requests": fast}), 0, 1, 0)

    def test_alerts_use_only_bounded_aggregations(self):
        config = yaml.safe_load(Path(__file__).with_name("alerts.yml").read_text())
        group, = config["groups"]
        rules = group["rules"]
        self.assertEqual(len({rule["alert"] for rule in rules}), 3)
        for rule in rules:
            self.assertRegex(rule["for"], r"^[1-9][0-9]*m$")
            self.assertEqual(rule["labels"], {"severity": "warning"})
            self.assertNotIn("{{", rule["annotations"]["summary"])
            expr = rule["expr"]
            if "histogram_quantile" in expr:
                self.assertRegex(expr, r"^histogram_quantile\(0\.99, sum by \(job, le\) "
                                 r"\(rate\(paseo_daemon_request_duration_milliseconds_bucket\[5m\]\)\)\) > 50 "
                                 r"and on \(job\) sum by \(job\) "
                                 r"\(rate\(paseo_daemon_request_duration_milliseconds_count\[5m\]\)\) > 1$")
            else:
                self.assertRegex(expr, r"^max by \(job\) \(paseo_daemon_(queue_depth|process_rss_bytes)\) > [0-9 *]+$")


if __name__ == "__main__":
    unittest.main()
