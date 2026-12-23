import sys
from pathlib import Path
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from ws_fairness.metrics import Requests, Series, TIMEOUT_NS, compare


class Accounting(unittest.TestCase):
    def test_reply_by_id_not_arrival_or_lexical_order(self):
        rpc = Requests(3)
        rpc.send('x9', 1)
        rpc.send('x10', 1_000_001)
        rpc.send('other', 2_000_001)
        rpc.reply('x10', 3_000_001)
        rpc.reply('x9', TIMEOUT_NS + 2)
        rpc.reply('x9', 2 * TIMEOUT_NS)
        self.assertEqual(rpc.waits, {2: 2_000_000, 1: TIMEOUT_NS + 1})
        self.assertEqual(rpc.report(), {
            'expected': 3, 'received': 2, 'missing': 1, 'late': 1, 'timeouts': 2,
            'duplicates': 1, 'out_of_order': 1, 'insufficient_samples': True,
            'p99_ms': None, 'max_ms': 1000.0,
        })
        with self.assertRaises(ValueError):
            rpc.reply('unknown', 1)
        with self.assertRaises(ValueError):
            rpc.send('x9', 2)

    def test_holes_tail_and_duplicate_are_independent(self):
        series = Series(7)
        for seq in (2, 4, 2, 3, 1, 6):
            series.observe(seq, 1, TIMEOUT_NS + 1)
        result = series.report()
        self.assertEqual(result['missing'], 2)  # 5 and 7, not 1 and 3
        self.assertEqual(result['timeouts'], 2)
        self.assertEqual(result['duplicates'], 1)
        self.assertEqual(result['out_of_order'], 2)
        for seq, sent in ((True, 1), (0, 1), (8, 1), (5, 3)):
            with self.assertRaises(ValueError):
                series.observe(seq, sent, 2)

    def test_minimum_nearest_rank_and_missing_delta(self):
        series = Series(100)
        empty = series.report()
        self.assertIsNone(empty['max_ms'])
        self.assertIsNone(empty['p99_ms'])
        for seq in range(1, 100):
            series.observe(seq, 1, 1 + seq * 1_000_000)
        small = series.report()
        self.assertIsNone(small['p99_ms'])
        self.assertEqual(small['max_ms'], 99)
        series.observe(100, 1, 100_000_001)
        full = series.report()
        self.assertFalse(full['insufficient_samples'])
        self.assertEqual(full['p99_ms'], 99)
        self.assertEqual(full['max_ms'], 100)
        delta = compare([{'case': case, 'rpc': data} for case, data in
                         [('idle', empty), ('mixed', full), ('split', small)]])
        self.assertEqual(delta['mixed_minus_split'], {'p99_ms': None, 'max_ms': 1})
        self.assertIsNone(delta['mixed_minus_idle']['max_ms'])
