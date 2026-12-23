"""Negative checks for the RP-7B oracle; no daemon or provider substitutes."""
import json
from pathlib import Path
import tempfile
import unittest

from oracle import CheckError, Row, after_page, differences, persisted, row


class OracleTests(unittest.TestCase):
    def test_equal_lengths_cannot_hide_loss_at_join(self):
        expected = [Row(seq, b"a") for seq in range(1, 6)]
        self.assertFalse(any(differences(expected, expected).values()))
        observed = expected[:2] + [Row(2, b"a"), Row(5, b"b"), Row(4, b"a")]
        self.assertEqual(differences(expected, observed), {
            "missing": 1, "duplicates": 1, "out_of_order": 1,
            "content_mismatch": 1, "unexpected": 0,
        })

    def test_durable_reference_rejects_gaps_and_bad_peer_content(self):
        prompt = {"seq": 1, "provider": "pi", "item": {"type": "user_message"}}
        item = {"type": "assistant_message",
                "text": json.dumps({"agent": 0, "seq": 1, "payload": "xx"})}
        event = {"seq": 2, "provider": "pi", "item": item}
        with tempfile.TemporaryDirectory(dir="/tmp") as directory:
            timeline = Path(directory) / "test.jsonl"
            timeline.write_text(json.dumps(prompt) + "\n" + json.dumps(event) + "\n")
            self.assertEqual(persisted(timeline, 2), [row(1, prompt), row(2, event)])
            with self.assertRaises(CheckError):
                persisted(timeline, 1)
            timeline.write_text(json.dumps(prompt) + "\n" + json.dumps(dict(event, seq=3)) + "\n")
            with self.assertRaises(CheckError):
                persisted(timeline, 2)

    def test_after_page_respects_cursor_and_live_boundary(self):
        cursor = {"epoch": "e", "seq": 5}
        end = {"epoch": "e", "seq": 6}
        entry = {"seqStart": 6, "seqEnd": 6, "provider": "pi", "item": {"text": "a"}}
        page = {"agentId": "a", "epoch": "e", "projection": "canonical", "direction": "after",
                "reset": False, "gap": False, "staleCursor": False,
                "startCursor": end, "endCursor": end, "entries": [entry]}
        self.assertEqual(after_page(page, "a", cursor, 1), [row(6, entry)])
        for bad in ({"epoch": "other"}, {"reset": True}, {"staleCursor": True}, {"gap": True},
                    {"entries": []}, {"entries": [entry, entry]}, {"endCursor": cursor},
                    {"entries": [dict(entry, seqEnd=7)]}):
            with self.subTest(bad=bad), self.assertRaises(CheckError):
                after_page(page | bad, "a", cursor, 1)
        with self.assertRaises(CheckError):
            after_page(page, "a", end, 1)


if __name__ == "__main__":
    unittest.main()
