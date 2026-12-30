"""The local summary must preserve observable failures without inferring their order."""
import json
from pathlib import Path
import sys
import unittest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from diagnostics import stream_details, ws_timings
from benchlib.model import OPERATIONS, RequestStats
from verify import metrics


class DiagnosticTests(unittest.TestCase):
    def test_ws_uses_completion_order_and_matching_service_sample(self):
        buckets = {key: RequestStats() for key in ("persistent", *(f"persistent.{op}" for op in OPERATIONS))}

        def append(op, dispatch, completed):
            for stats in (buckets["persistent"], buckets[f"persistent.{op}"]):
                stats.offered += 1
                stats.success(0, dispatch, completed)

        def requests():
            return {k: stats.report(300) for k, stats in buckets.items()}

        append("logs", 0, .001)
        append("workspace_ls", .030, .050)
        for _ in range(98):
            append("workspace_ls", 0, .040)
        append("workspace_ls", .090, .100)
        info = metrics({"requests": requests()})["ws_timings"]
        self.assertEqual(info["at_or_above_50ms"], 2)
        first = info["first_at_or_above_50ms"]
        self.assertEqual((first["success_ordinal"], first["operation"]), (2, "workspace_ls"))
        self.assertAlmostEqual(first["before_dispatch_ms"], 30)
        self.assertAlmostEqual(first["after_dispatch_ms"], 20)
        # Service P99 alone would be 40 ms, a different completion.
        tail = info["p99_by_operation"]["persistent.workspace_ls"]
        self.assertEqual(tail["success_ordinal"], 1)
        self.assertEqual(tail["latency_ms"], 50)
        self.assertAlmostEqual(tail["after_dispatch_ms"], 20)
        self.assertIsNone(info["p99_by_operation"]["persistent.inspect"])
        append("inspect", .030, .050)
        self.assertIsNone(ws_timings(requests())["first_at_or_above_50ms"]["operation"])
        buckets["persistent.logs"].service_ms[0] = .01
        self.assertIsNone(ws_timings(requests()))  # individual summaries valid but pairs disagree
        buckets["persistent"].service_ms.pop()
        self.assertIsNone(ws_timings(requests()))
        self.assertIsNone(ws_timings({}))

    def test_subscriber_shortage_and_stream_error_are_independent(self):
        measured = {str(i): 5400 for i in range(50)}
        subscriptions = {str(i): dict(agent=i % 10, first_seq=1, first_event_after_ms=3,
                                     events=5501, last_seq=5501, error_codes={}) for i in range(50)}
        measured["41"] -= 1
        subscriptions["9"]["error_codes"] = {"stream_timeout": 2, "private-text": 1}
        agents = {"1": {"source": {"healthy": True, "emitted": 5497, "state_age_ms": 200}}}
        row = {"streams": {"by_connection": measured},
               "stream_diagnostics": {"by_subscription": subscriptions, "by_agent": agents},
               "benchmark_target": {"provider_source_failures": {"1": "peer_source_unhealthy", "9": "private-text"}}}
        info = metrics(row)["stream_details"]
        bad = info["subscription_problems"]
        self.assertEqual(set(bad), {"9", "41"})
        self.assertEqual(bad["9"]["error_codes"], {"stream_timeout": 2, "unrecognized_error": 1})
        self.assertEqual(bad["41"]["measurement_events"], 5399)
        self.assertEqual(bad["41"]["error_codes"], {})
        self.assertEqual(bad["41"]["last_seq_earliest_emit_s_since_epoch"], 275)
        source = info["sources"]["1"]
        self.assertEqual(source["reader_last_seq"], dict.fromkeys(("1", "11", "21", "31", "41"), 5501))
        self.assertTrue(source["final_healthy"] and source["monitor_failure"])
        self.assertEqual(source["monitor_error_code"], "peer_source_unhealthy")
        self.assertIsNone(info["sources"]["9"]["monitor_error_code"])
        self.assertNotIn("private-text", json.dumps(info))
        del row["benchmark_target"]["provider_source_failures"]
        del subscriptions["41"]
        subscriptions["1"]["agent"] = True
        subscriptions["11"]["last_seq"] = "private-text"
        subscriptions["31"].update(last_seq=4202, events=4202, error_codes={"stream_timeout": 1})
        measured["31"] = 4201
        info = stream_details(row)
        self.assertIsNone(info["sources"]["1"]["monitor_failure"])
        self.assertIsNone(info["subscription_problems"]["41"]["events"])
        self.assertEqual(info["sources"]["1"]["reader_last_seq"],
                         {"1": None, "11": None, "21": 5501, "31": 4202, "41": None})
        self.assertEqual(info["subscription_problems"]["31"]["last_seq_earliest_emit_s_since_epoch"], 210.05)
        self.assertNotIn("private-text", json.dumps(info))
        self.assertIsNone(stream_details({}))


if __name__ == "__main__":
    unittest.main()
