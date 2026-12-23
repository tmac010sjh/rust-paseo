"""Deterministic window boundaries; verify.py covers real process and WS behavior."""
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from upgrade_drain.probes import Samples


class ObservationWindows(unittest.TestCase):
    def test_success_gap_is_not_downtime(self):
        samples = Samples()
        samples.record(0, 0.01)
        samples.record(1, 1.05)
        result = samples.report(2)
        self.assertEqual(result["max_start_gap_ms"], 1000)
        self.assertEqual(result["longest_unavailable_ms"], 0)
        self.assertEqual(result["failures"], 0)

    def test_consecutive_failures_and_recovery(self):
        samples = Samples()
        samples.record(0, 0.2, "timeout")
        samples.record(0.3, 0.4, "refused")
        samples.record(0.5, 0.6)
        samples.record(0.7, 0.8, "refused")
        samples.record(0.9, 1)
        result = samples.report(2)
        self.assertEqual(result["attempts"], 5)
        self.assertEqual(result["failures"], 3)
        self.assertEqual(result["first_error"], "timeout")
        self.assertEqual(result["longest_unavailable_ms"], 600)
        self.assertFalse(result["unrecovered"])

    def test_unrecovered_tail_ends_at_observation_stop(self):
        samples = Samples()
        samples.record(1, 1.2, "wrong_backend")
        self.assertEqual(samples.report(1.5)["longest_unavailable_ms"], 500)
        self.assertTrue(samples.report(1.5)["unrecovered"])


if __name__ == "__main__":
    unittest.main()
