import unittest

from common import Invalid, PACKAGES, counts, gate, workspace
from probe import sensitivity


class Gates(unittest.TestCase):
    def setUp(self):
        self.result = {name: {'c0': counts(95, 100), 'c1': counts(95, 100)} for name in PACKAGES}
        self.limits = {'c0': '95', 'c1': '95.0'}

    def test_exact_threshold_and_unrounded_miss(self):
        gate(PACKAGES, self.result, self.limits)
        for metric in self.limits:
            self.result[PACKAGES[0]][metric] = counts(94999, 100000)
            gate(PACKAGES, self.result, None)
            with self.assertRaisesRegex(Invalid, 'below threshold'):
                gate(PACKAGES, self.result, self.limits)
            self.setUp()

    def test_missing_package_even_in_baseline(self):
        for name in PACKAGES:
            with self.assertRaisesRegex(Invalid, 'missing'):
                gate(PACKAGES, {k: v for k, v in self.result.items() if k != name}, None)

    def test_bad_or_missing_denominator(self):
        for metric in self.limits:
            for value in (counts(0, 0), counts(2, 1), {}, counts(0, None)):
                self.result[PACKAGES[-1]][metric] = value
                with self.assertRaisesRegex(Invalid, 'invalid'):
                    gate(PACKAGES, self.result, None)
            self.setUp()

    def test_insensitive_probe(self):
        for hits in (counts(0, 0), counts(1, 2), counts(2, 2)):
            with self.assertRaisesRegex(Invalid, 'insensitive'):
                sensitivity(hits, hits)

    def test_second_run_fails_before_queue(self):
        with workspace(), self.assertRaisesRegex(Invalid, 'busy'), workspace():
            self.fail('nested lock allowed')


if __name__ == '__main__':
    unittest.main()
