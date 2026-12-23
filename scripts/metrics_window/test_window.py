"""Deterministic boundary cases; the live replay lives in verify.py."""

from dataclasses import replace
import unittest

from window import SECOND, Sample, windows
from contract import ContractError, Histogram, Snapshot, STORAGE


def histogram(first=0, second=0, total=0):
    return Histogram((first, second, 0, 0, 0, 0, 0, 0, 0), first + second, total)


def point(t, storage=0, depth=0, *, generation=1, instance="a", requests=None, stream=None):
    snapshot = Snapshot({"queueDepth": depth}, storage, {
        "requests": requests or histogram(), "streamFirstByte": stream or histogram(),
    })
    return Sample(instance, generation, t * SECOND, snapshot)


def summarize(*samples):
    return windows(samples, max_gap_ns=60 * SECOND)


class WindowTests(unittest.TestCase):
    def test_empty_and_singleton_have_no_rate(self):
        self.assertEqual(summarize(), {})
        lone = point(0, 42, 17)
        result = summarize(lone, lone)["a", 1]
        self.assertEqual(result.samples, 1)
        self.assertFalse(any(result.delta.values()))
        self.assertEqual(result.peak_per_second, {})
        self.assertEqual(result.mean_per_second, {})
        self.assertEqual(result.queue_over_ns, 0)

    def test_interleaved_instances_and_larger_first_value_after_restart(self):
        points = [point(0, 9, 20), point(0, 4, instance="b"), point(2, 11, 20),
                  point(3, 3000, 20, generation=2), point(4, 12, instance="b"),
                  point(5, 3002, 20, generation=2)]
        results = summarize(*reversed(points), *points)
        self.assertEqual(set(results), {("a", 1), ("a", 2), ("b", 1)})
        for gen in (1, 2):
            w = results["a", gen]
            self.assertEqual(w.delta[STORAGE], 2)
            self.assertEqual(w.peak_per_second[STORAGE], 1)
            self.assertEqual(w.longest_over_ns, 2 * SECOND)
        self.assertEqual(results["b", 1].delta[STORAGE], 8)
        self.assertEqual(results["b", 1].mean_per_second[STORAGE], 2)

    def test_missing_point_uses_full_elapsed_time_and_integer_delta(self):
        base = 2**64 - 20
        a, b, c = point(0, base), point(1, base + 4), point(4, base + 7)
        clean = summarize(a, b, c)["a", 1]
        sparse = summarize(c, a, a)["a", 1]
        self.assertEqual(clean.delta[STORAGE], 7)
        self.assertEqual(clean.peak_per_second[STORAGE], 4)
        self.assertEqual(clean.mean_per_second[STORAGE], 1.75)
        self.assertEqual(sparse.peak_per_second[STORAGE], 1.75)

    def test_threshold_consecutive_duration_and_gap(self):
        # Five minutes above 16, an exact-threshold break, then a missing scrape.
        points = [point(t, t, 16 if t == 360 else 17) for t in range(0, 721, 60) if t != 540]
        w = summarize(*points)["a", 1]
        self.assertEqual(w.queue_over_ns, (300 + 60 + 120) * SECOND)
        self.assertEqual(w.longest_over_ns, 300 * SECOND)
        self.assertEqual(w.gap_ns, 120 * SECOND)
        self.assertEqual(w.peak_per_second[STORAGE], 1)
        self.assertEqual(w.delta[STORAGE], 720)

    def test_uninterrupted_high_samples_do_not_bridge_a_gap(self):
        points = [point(t, depth=30) for t in (0, 60, 121, 181)]
        w = summarize(*points)["a", 1]
        self.assertEqual(w.longest_over_ns, 60 * SECOND)
        self.assertEqual(w.queue_over_ns, 120 * SECOND)
        self.assertEqual(w.gap_ns, 61 * SECOND)

    def test_cumulative_histogram_deltas_and_rates(self):
        a = point(0, requests=histogram(2, 1, 3))
        b = point(2, requests=histogram(3, 3, 10), stream=histogram(0, 1, 4))
        w = summarize(a, b)["a", 1]
        prefix = "request_duration_milliseconds"
        for le, expected in [("1", 1), ("5", 3), ("+Inf", 3)]:
            self.assertEqual(w.delta[f'{prefix}_bucket{{le="{le}"}}'], expected)
        self.assertEqual(w.delta[prefix + "_count"], 3)
        self.assertEqual(w.delta[prefix + "_sum"], 7)
        self.assertEqual(w.peak_per_second["stream_first_byte_duration_milliseconds_count"], 0.5)
        self.assertEqual(w.mean_per_second["stream_first_byte_duration_milliseconds_sum"], 2)

    def test_reject_ambiguous_or_regressing_samples(self):
        a = point(1, 3, requests=histogram(1, 1, 4))
        for bad in (point(1, 5), replace(a, generation=2), replace(a, at_ns=-1),
                    point(2, 3, generation=0), point(2, 2, requests=histogram(1, 1, 4)),
                    point(2, 4, requests=histogram(1, 2, 3)),  # sum rollback
                    point(2, 4, requests=histogram(4, 0, 4))):  # hidden disjoint-bin loss
            with self.assertRaises(ContractError):
                summarize(a, bad)
        with self.assertRaises(ContractError):
            windows([a], max_gap_ns=0)


if __name__ == "__main__":
    unittest.main()
