"""Deterministic accounting checks; verify.py exercises real processes and RPCs."""
from pathlib import Path
import sys
import unittest

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from benchlib.websocket import WebSocketError
from upgrade_drain.loopback import DrillError
from upgrade_revert.observations import Observations


class Accounting(unittest.TestCase):
    def test_recovery_requires_entry_success(self):
        log = Observations(iter(range(10)).__next__)
        with self.assertRaises(WebSocketError):
            with log.read("candidate_exit", "entry", "candidate", "held") as request:
                raise WebSocketError("peer_closed")
        with log.read("exit", "held_old", "old", "held"):
            pass
        with log.read("exit", "readiness", "old", "direct"):
            pass
        with log.read("fallback", "entry", "old", "fresh", retry_of=request):
            pass
        result = log.report()
        self.assertEqual(log.requests[0]["error"], "peer_closed")
        self.assertEqual(result["failed_attempts"], 1)
        self.assertEqual(result["failed_reads"], 0)
        self.assertEqual(result["logical_reads"], 3)
        self.assertEqual(result["longest_unavailable_ms"], 7000)
        self.assertEqual(result["streams"]["entry"]["max_start_gap_ms"], 6000)
        self.assertEqual([(r["request"], r["attempt"], r["served_by"]) for r in log.requests],
                         [(1, 1, None), (2, 1, "old"), (3, 1, "old"), (1, 2, "old")])

    def test_failed_retry_keeps_outage_open_and_no_third_attempt(self):
        log = Observations(iter([0, 1, 2, 3, 4, 6]).__next__)
        with self.assertRaises(WebSocketError):
            with log.read("candidate_exit", "entry", "candidate", "held") as request:
                raise WebSocketError("session_read_failed")
        with self.assertRaises(TimeoutError):
            with log.read("fallback", "entry", "old", "fresh", retry_of=request):
                raise TimeoutError
        with self.assertRaises(DrillError):
            with log.read("fallback", "entry", "old", "fresh", retry_of=request):
                self.fail("unexpected retry")
        result = log.report()
        self.assertEqual(result["failed_attempts"], 2)
        self.assertEqual(result["failed_reads"], 1)
        self.assertTrue(result["streams"]["entry"]["unrecovered"])
        self.assertEqual(result["longest_unavailable_ms"], 5000)

    def test_other_failures_are_not_retryable(self):
        for error in (TimeoutError(), DrillError("wrong_backend"), WebSocketError("private detail")):
            with self.subTest(error=type(error).__name__):
                log = Observations()
                with self.assertRaises(type(error)):
                    with log.read("candidate_exit", "entry", "candidate", "held") as request:
                        raise error
                with self.assertRaises(DrillError):
                    with log.read("fallback", "entry", "old", "fresh", retry_of=request):
                        self.fail("unexpected retry")
                self.assertNotIn("private detail", str(log.report()))
                self.assertEqual(log.report()["failed_reads"], 1)

    def test_direct_check_does_not_count_as_entry_outage(self):
        log = Observations(iter(range(4)).__next__)
        with self.assertRaises(DrillError):
            with log.read("ready", "readiness", "candidate_1", "direct"):
                raise DrillError("wrong_backend")
        result = log.report()
        self.assertEqual(result["failed_reads"], 1)
        self.assertEqual(result["streams"]["readiness"]["longest_unavailable_ms"], 2000)
        self.assertEqual(result["longest_unavailable_ms"], 0)
        self.assertIsNone(log.requests[0]["served_by"])


if __name__ == "__main__":
    unittest.main()
