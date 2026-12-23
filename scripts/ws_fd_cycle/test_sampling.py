"""Boundary cases for the exact detector used by the real-process checks."""
import unittest

from sampling import CheckError, summarize, validate, verdict


BASE = dict(socket=2, pipe=2, file=1, anon_inode=2, other=1, total=8)
LIVE = dict(BASE, socket=3, total=9)


def window(*counts, budget=1.0):
    return summarize(BASE, [(i * 0.1, c) for i, c in enumerate(counts)], budget)


class SamplingTests(unittest.TestCase):
    def setUp(self):
        self.row = {"before": BASE, "live": LIVE, **window(BASE, BASE, BASE)}

    def test_only_consecutive_idle_samples_count(self):
        result = window(BASE, BASE, LIVE, BASE, BASE, BASE)
        self.assertEqual(result["state"], "transient")
        self.assertEqual(result["recovery_ms"], 300)
        self.assertEqual(result["elapsed_ms"], 500)
        self.assertTrue(verdict(BASE, [{**self.row, **result}], 1, BASE)["ok"])

    def test_late_confirmation_is_not_recovery(self):
        result = window(BASE, BASE, BASE, budget=0.19)
        self.assertIsNone(result["recovery_ms"])
        self.assertFalse(verdict(BASE, [{**self.row, **result}], 1, BASE)["ok"])

    def test_equal_total_does_not_hide_replacement(self):
        swapped = dict(BASE, socket=3, file=0)
        row = {**self.row, **window(swapped, swapped, swapped, budget=0.2)}
        result = verdict(BASE, [row] * 3, 3, BASE)
        self.assertFalse(result["ok"])
        self.assertEqual(result["retained"], 3)
        self.assertEqual(result["growth"], [])

    def test_growth_every_other_round(self):
        rows = []
        for n in (1, 1, 2, 2, 3, 3):
            held = dict(BASE, file=BASE["file"] + n, total=BASE["total"] + n)
            rows.append({**self.row, **window(held, held, held, budget=0.2)})
        result = verdict(BASE, rows, 6, BASE)
        self.assertFalse(result["ok"])
        self.assertEqual(result["growth"], ["file"])

    def test_missing_or_incomplete_samples_fail(self):
        for counts in (None, {}, dict(BASE, total=7), dict(BASE, file=True),
                       dict.fromkeys(BASE, 0), {k: n for k, n in BASE.items() if k != "pipe"}):
            with self.assertRaises(CheckError):
                validate(counts)
        for polls in ([], [BASE, BASE], [None, BASE, BASE, BASE], [LIVE, BASE, BASE]):
            with self.assertRaises(CheckError):
                window(*polls)
        for key in ("before", "live", "immediate", "tail", "samples", "recovery_ms", "elapsed_ms"):
            row = self.row.copy()
            del row[key]
            with self.assertRaises(CheckError):
                verdict(BASE, [row], 1, BASE)
        with self.assertRaises(CheckError):
            verdict(BASE, [self.row], 2, BASE)
        with self.assertRaises(CheckError):
            verdict(BASE, [self.row], 1, None)

    def test_idle_and_live_barriers(self):
        self.assertFalse(verdict(BASE, [self.row], 1, LIVE)["ok"])
        self.assertFalse(verdict(BASE, [dict(self.row, before=LIVE)], 1, BASE)["ok"])
        with self.assertRaises(CheckError):
            verdict(BASE, [dict(self.row, live=BASE)], 1, BASE)
