"""Small, independently specified timelines for the counter-reset verifier."""

from dataclasses import replace
import unittest

from accounting import Bridge, Counters, Sample, windows
from contract import ContractError, Histogram, Snapshot


def hist(first=0, second=0, overflow=0, ms=0):
    return Histogram((first, second, 0, 0, 0, 0, 0, 0, overflow), first + second + overflow, ms)


def point(t, n=None, boot=1, instance="a", *, requests=None, stream=None):
    values = None if n is None else Counters(n, requests or hist(n), stream or hist())
    return Sample(instance, boot, t, values)


def window(*points):
    return windows(points)["a", 1]


class AccountingTests(unittest.TestCase):
    def test_missing_baseline_and_lone_point_are_not_zero(self):
        self.assertEqual(windows([]), {})
        for samples in [(point(1),), (point(1, 7),), (point(1), point(2)),
                        (point(1), point(2, 8)), (point(1, 4), point(2))]:
            w = window(*samples)
            self.assertIsNone(w.total)
            self.assertEqual(w.deltas, (None,) * len(samples))
            self.assertEqual(w.bridges, ())

    def test_gaps_and_measured_zero(self):
        w = window(point(0, 5), point(1), point(2), point(3, 12), point(4, 12), point(5, 13))
        self.assertEqual(w.deltas, (None, None, None, None, point(0, 0).counters, point(0, 1).counters))
        self.assertEqual(w.bridges, (Bridge(0, 3, point(0, 7).counters),))
        self.assertEqual(w.total, point(0, 8).counters)

    def test_unknown_edges_do_not_hide_internal_interval(self):
        for points in [(point(0), point(1, 7), point(2, 9)),
                       (point(1, 7), point(2, 9), point(3))]:
            w = window(*points)
            self.assertIsNone(w.total)
            self.assertEqual([d.storage for d in w.deltas if d is not None], [2])

    def test_interleaved_reordered_retried_and_restarted(self):
        points = [point(0, 1), point(0, 10, instance="b"), point(1, 7), point(2, 11, 2),
                  point(3, 12, 2), point(4, 0, 3), point(5, 13, instance="b")]
        results = windows([*reversed(points), *points])
        self.assertEqual(results, windows(points))
        self.assertEqual(results["a", 1].total.storage, 6)
        self.assertEqual(results["a", 2].deltas, (None, point(0, 1).counters))
        self.assertIsNone(results["a", 3].total)
        self.assertEqual(results["b", 1].total.storage, 3)

    def test_gaps_straddling_restart_have_no_bridge(self):
        result = windows([point(1, 3), point(2), point(3, boot=2), point(4, 6, 2)])
        for w in result.values():
            self.assertIsNone(w.total)
            self.assertEqual(w.bridges, ())
            self.assertEqual(w.deltas, (None, None))

    def test_conflicts_and_invalid_identity(self):
        p = point(1, 1)
        for other in (point(1), point(1, 2), point(1, 1, 2), point(0, 0, 2),
                      replace(p, instance=""), replace(p, at_ns=-1), replace(p, generation=True)):
            with self.assertRaises(ContractError):
                windows([other, p])

    def test_dual_histograms_and_large_exact_counts(self):
        start = 2**64 - 5
        a = point(1, start, requests=hist(2, 1, ms=3), stream=hist(2, ms=2))
        b = point(2, start + 3, requests=hist(2, 3, 1, 2011), stream=hist(5, ms=3))
        self.assertEqual(window(a, b).total, Counters(3, hist(0, 2, 1, 2008), hist(3, ms=1)))

    def test_same_generation_regression_even_if_final_reading_recovers(self):
        for middle in (point(2, 2), point(2, 2, requests=hist(5))):
            with self.assertRaisesRegex(ContractError, "storage_regression"):
                window(point(0, 3), point(1), middle, point(3, 8))

    def test_count_sum_and_disjoint_bucket_regression(self):
        for family in ("requests", "stream"):
            for a, b, error in [(hist(2), hist(1), "count_regression"),
                                (hist(1, ms=1), hist(2), "sum_regression"),
                                # Cumulative buckets and count grow, but (1,5] shrinks.
                                (hist(0, 1, ms=2), hist(3, ms=3), "bucket_regression")]:
                with self.assertRaisesRegex(ContractError, error):
                    window(point(0, 1, **{family: a}), point(1, 2, **{family: b}))

    def test_impossible_sum_increment_despite_valid_endpoints(self):
        with self.assertRaisesRegex(ContractError, "duration_range"):
            window(point(1, 2, requests=hist(2)), point(2, 3, requests=hist(3, ms=3)))
        with self.assertRaisesRegex(ContractError, "duration_range"):
            point(1, 1, stream=hist(overflow=1, ms=1000))

    def test_gauges_are_not_counters(self):
        a = Snapshot({"queueDepth": 10}, 7, {"requests": hist(8), "streamFirstByte": hist()})
        b = replace(a, gauges={"queueDepth": 0})
        self.assertEqual(Counters.from_snapshot(a), Counters.from_snapshot(b))


if __name__ == "__main__":
    unittest.main()
