"""No interpolating or dropping the final partial CPU interval."""

from dataclasses import replace
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from benchlib.process import ProcSample, daemon_intervals


class IntervalTests(unittest.TestCase):
    def setUp(self):
        self.samples = [ProcSample(101 + t, u + s, rss, 123, rss + 4, u, s)
                        for t, u, s, rss in [(0, 0, 0, 5), (28, 2, 0, 6), (31, 3, 1, 9),
                                            (60, 6, 1, 8), (61, 6, 1, 8), (64, 7, 2, 8)]]

    def test_actual_spans_share_boundaries_and_conserve_cpu(self):
        rows = daemon_intervals(self.samples, 0)
        self.assertEqual([(r['start_s'], r['end_s']) for r in rows], [(0, 31), (31, 61), (61, 64)])
        self.assertEqual(rows[0]['rss_max_mib'], 9)
        self.assertEqual(rows[1]['vmhwm_mib'], 13)
        for key, expected in [('cpu_mean_pct', 9), ('user_cpu_mean_pct', 7),
                              ('system_cpu_mean_pct', 2)]:
            total = sum((r['end_s'] - r['start_s']) * r[key] / 100 for r in rows)
            self.assertAlmostEqual(total, expected)

    def test_invalid_sampling_does_not_bridge_intervals(self):
        self.assertIsNone(daemon_intervals(self.samples, 1))
        self.assertIsNone(daemon_intervals(self.samples[:1], 0))
        for fields in ({'start_ticks': 124}, {'user_seconds': 0}, {'system_seconds': None}, {'wall': 101}):
            samples = list(self.samples)
            samples[2] = replace(samples[2], **fields)
            self.assertIsNone(daemon_intervals(samples, 0))


if __name__ == '__main__':
    unittest.main()
