"""Negative controls for the RP-8V byte and exit-status checks (no subprocess mocks)."""
import json
from pathlib import Path
import sys
import unittest

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from cli_history.oracle import CheckError
from cli_pipe.pipe_cases import FORMATS, check_result, wire


ROWS = [("user_message", "start"), ("assistant_message", "one"), ("assistant_message", "two")]


class PipeCases(unittest.TestCase):
    def test_first_record_is_not_a_document_header(self):
        for fmt in FORMATS:
            with self.subTest(fmt=fmt):
                whole, first, _ = wire(fmt, "id", ROWS)
                self.assertTrue(whole.startswith(first))
                if fmt == "table":
                    self.assertEqual(first, b"[User] start\n")
                elif fmt == "json":
                    items = json.loads(first.rstrip().removesuffix(b",") + b"]}")["items"]
                    self.assertEqual([item["text"] for item in items], ["start"])
                else:
                    self.assertIn(b'"text": "start"\n', first)
                    self.assertEqual(first.count(b"  -\n"), 1)
                    self.assertTrue(whole[len(first):].startswith(b"  -\n"))

    def test_zero_exit_cannot_hide_truncation_or_wrong_sequence(self):
        for fmt in FORMATS:
            image = wire(fmt, "id", ROWS)
            whole, first, _ = image
            swapped = wire(fmt, "id", [ROWS[0], ROWS[2], ROWS[1]])[0]
            for mode in ("full", "pause"):
                for data in (first, whole[:-1], whole + b"\n", swapped):
                    with self.subTest(fmt=fmt, mode=mode, size=len(data)):
                        with self.assertRaisesRegex(CheckError, "stdout_mismatch"):
                            check_result(mode, image, data, 0, b"")

    def test_close_requires_exact_prefix_and_explicit_write_error(self):
        for fmt in FORMATS:
            image = wire(fmt, "id", ROWS)
            whole, first, error = image
            for data, code, stderr in ((first, 0, b""), (first, -13, b""), (first, 1, b""),
                                       (first, 1, error + b"panicked"), (whole, 1, error),
                                       (first[:-1], 1, error)):
                with self.subTest(fmt=fmt, code=code, size=len(data)):
                    with self.assertRaises(CheckError):
                        check_result("close", image, data, code, stderr)


if __name__ == "__main__":
    unittest.main()
