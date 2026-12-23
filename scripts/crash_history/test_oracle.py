"""Negative controls for the crash boundary and page oracle (no daemon required)."""
import json
from pathlib import Path
import sys
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from crash_history.oracle import CheckError, fixture, pages, snapshot


def row(seq, record):
    return {"seq": seq, "provider": "pi", "turnId": record.turn,
            "item": {"type": record.kind, "text": record.text}}


def encode(rows):
    return b"".join(json.dumps(record).encode() + b"\n" for record in rows)


class Boundary(unittest.TestCase):
    def setUp(self):
        self.records = fixture(6, "interrupted", 4)
        self.rows = [row(i, item) for i, item in enumerate(self.records, 1)]
        self.complete = encode(self.rows[:3])

    def read(self, data):
        return snapshot(data, self.records[:3], pending=self.records[3:])

    def test_unacknowledged_complete_row_is_required_after_restart(self):
        prefix = encode(self.rows[:4])
        seen = self.read(prefix + b'{"seq":')
        self.assertEqual(seen.prefix, prefix)
        self.assertEqual(seen.partial_bytes, 7)
        self.assertEqual(seen.rows, self.rows[:4])
        with self.assertRaises(CheckError):
            snapshot(self.complete, self.records[:4], seen.prefix)
        snapshot(prefix, self.records[:4], seen.prefix)

    def test_reject_bad_prefix_and_invalid_suffix(self):
        for data in (self.complete[:-1], encode(self.rows[:2]), encode(self.rows[:2] * 2),
                     self.complete + b"{bad}\n", encode(self.rows + self.rows[-1:]),
                     encode(self.rows[:3] + [dict(self.rows[4], seq=4)]),
                     encode(self.rows[:3] + [dict(self.rows[3], turnId="other")]),
                     encode(self.rows[:3] + [dict(self.rows[3], seq=3)]),
                     encode(self.rows) + b"extra"):
            with self.subTest(size=len(data)), self.assertRaises(CheckError):
                self.read(data)

    def test_reject_rewritten_prefix_or_unrepaired_tail(self):
        for data in (self.complete.replace(b": ", b":"), self.complete + b"unfinished"):
            with self.assertRaises(CheckError):
                snapshot(data, self.records[:3], self.complete)


class PageBoundary(unittest.IsolatedAsyncioTestCase):
    async def test_reject_truncated_duplicate_or_early_end(self):
        rows = [row(i, item) for i, item in enumerate(fixture(1, "t", 2), 1)]

        async def request(req):
            tail = req["direction"] == "tail"
            first, last = (2, 3) if tail else (1, 1)
            entries = [dict(rows[i - 1], seqStart=i, seqEnd=i) for i in range(first, last + 1)]
            page = dict(req, epoch="e", reset=False, staleCursor=False, gap=False, entries=entries,
                        startCursor=dict(epoch="e", seq=first), endCursor=dict(epoch="e", seq=last),
                        window=dict(minSeq=1, maxSeq=3, nextSeq=4), hasOlder=tail, hasNewer=not tail)
            if tail:
                if fault == "short":
                    entries.pop()
                elif fault == "early":
                    page["hasOlder"] = False
            else:
                self.assertEqual(req["cursor"], dict(epoch="e", seq=2))
                if fault == "overlap":
                    entries[0] = dict(rows[1], seqStart=2, seqEnd=2)
                elif fault == "repeat":
                    entries[0]["item"] = rows[1]["item"]
            return page

        self.request = request
        fault = None
        self.assertEqual(await pages(self, "a", rows, "canonical", 2), 2)
        for fault in ("short", "early", "overlap", "repeat"):
            with self.subTest(fault=fault), self.assertRaises(CheckError):
                await pages(self, "a", rows, "canonical", 2)
