"""Regression cases where counting or comparing text alone would pass."""
from pathlib import Path
import sys
import unittest

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from cli_history.oracle import CLI_PAGE, CheckError
from upgrade_data.history import STAGES, check_items, turn


class HistoryTest(unittest.TestCase):
    def test_every_stage_splits_equal_text_across_pages(self):
        expected = []
        for (phase, numbers), total in zip(STAGES, (216, 243, 270), strict=True):
            for number in numbers:
                expected.extend(turn(phase, number))
            self.assertEqual(len(expected), total)
            self.assertEqual(len({item["messageId"] for item in expected}), total)
            cut = total - CLI_PAGE
            left, right = expected[cut - 1:cut + 1]
            self.assertEqual(left["text"], right["text"])
            check_items("valid", expected, expected)
            # Repeating the last item of the older page must not be accepted
            # as the first item of tail just because both replies read alike.
            with self.assertRaisesRegex(CheckError, "messageId index=0"):
                check_items("overlap", expected[cut:], [left, *expected[cut + 1:]])

    def test_missing_extra_reordered_or_corrupted(self):
        rows = turn("candidate", 201)
        for label, actual in (
            ("lost", rows[:-1]), ("extra", rows + [rows[-1]]),
            ("same-text swap", rows[:6] + [rows[7], rows[6], rows[8]]),
            ("duplicate", rows[:6] + [rows[7]] + rows[7:]),
            ("wrong role", [dict(rows[0], type="assistant_message"), *rows[1:]]),
            ("wrong text", [dict(rows[0], text="not for output"), *rows[1:]]),
        ):
            with self.subTest(label=label), self.assertRaises(CheckError) as error:
                check_items(label, rows, actual)
            self.assertNotIn("not for output", str(error.exception))


if __name__ == "__main__":
    unittest.main()
