"""Only missing targets: no live sessions, no model traffic, bounded activity windows."""

from collections import Counter
from copy import deepcopy
from pathlib import Path
import sys
import unittest

BASE = Path(__file__).resolve().parents[1] / "parity"
sys.path.insert(0, str(BASE.parents[1]))
try:
    from scripts.parity import matrix, agent_missing as missing
finally:
    sys.path.pop(0)


def responses(trace):
    return {r["message"]["message"]["payload"]["requestId"]: r for r in trace["records"][3::2]}


class MissingAgentTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.vector = matrix._load_json(BASE / "requests/agent-missing.json")
        cls.node = matrix._load_json(BASE / "traces/node-agent-missing.json")

        report = matrix.build_rpc_report(BASE / "traces")
        cls.items = {i["request_id"]: i for i in report["items"] if i["suite"] == missing.SUITE}
        cls.summary = next(s["agent_missing"] for s in report["suites"] if s["name"] == missing.SUITE)

    def test_typed_rejections_and_manual_repeat_controls(self):
        self.assertEqual(Counter(i["status"] for i in self.items.values()),
                         {"match": 9, "changed": 30, "unsupported": 11})
        for side in ("upstream", "rust"):
            summary = self.summary[side]
            self.assertEqual(len(summary["absent_reads"]), 8)
            self.assertEqual(len(summary["typed_send_rejections"]), 11)
            for key in summary["typed_send_rejections"]:
                self.assertIs(self.items[key][side]["accepted"], False)
                self.assertEqual(self.items[key]["changes"],
                                 [{"path": "/message/message/payload/error", "status": "changed"}])
            self.assertEqual({k for k, v in summary["controls"].items() if v["changes"]}, set() if side == "upstream" else
                             {"send-empty-text", "send-blank-both", "close-missing", "close-uuid"})
            self.assertEqual(summary["controls"]["send-repeat"]["base"], "send-keyed")
            self.assertEqual(summary["controls"]["send-reuse"]["base"], "send-keyed")
            self.assertIsNone(self.items["wait-bounded"][side]["lastMessage"])
            self.assertIsNone(self.items["wait"][side]["final"])
            self.assertIs(self.items["withdraw"][side]["withdrawn"], False)
            self.assertIs(self.items["promote-steer"][side]["promoted"], False)
        self.assertEqual(self.items["send-blank-both"]["upstream"]["error_fields"]["error"], "Agent identifier cannot be empty")
        self.assertEqual(self.items["send-blank-both"]["rust"]["error_fields"]["error"], "Message must contain 1..1048576 text bytes")

    def test_read_barriers_do_not_inherit_the_previous_error(self):
        self.assertEqual(len(self.summary["upstream"]["activity_before"]), 7)
        self.assertEqual(self.summary["rust"]["activity_before"], [])
        self.assertEqual(self.summary["rust"]["activity_after"], [])
        self.assertCountEqual(self.summary["upstream"]["activity_after"], self.summary["barriers"].values())
        for read, origin in self.summary["barriers"].items():
            self.assertEqual(self.items[read]["response_index"], self.items[origin]["response_index"] + 2)
            self.assertEqual(self.items[read]["status"], "match")
            self.assertEqual(self.items[origin]["upstream"]["events_after"], ["activity_log:error"])
            self.assertEqual(self.items[origin]["status"], "changed")
        self.assertEqual(self.items["refresh"]["rust"]["error_fields"]["code"], "UNSUPPORTED_REQUEST")
        self.assertEqual(self.items["delete-repeat"]["upstream"]["response_type"], "agent_deleted")
        self.assertEqual(self.items["close-missing"]["upstream"]["agents_count"], 0)
        self.assertIn("UUID", self.items["rewind"]["upstream"]["error_fields"]["error"])
        self.assertIn(missing.ABSENT_UUID, self.items["rewind-uuid"]["upstream"]["error_fields"]["error"])

    def test_controls_require_the_exact_empty_home_sequence(self):
        self.assertTrue(missing.reviewed(self.vector))
        self.assertEqual(len(self.vector), 50)
        methods = {r["message"]["type"] for r in self.vector}
        self.assertEqual(methods, {*missing.RESERVED, missing.FETCH, "agent.queue.sync.request"})
        matrix._validate_rpc_vector(self.vector, 5)
        for row in self.vector:
            req = row["message"]
            if req["type"] in missing.RESERVED:
                with self.assertRaisesRegex(matrix.MatrixError, "missing-Agent vector"):
                    matrix._validate_rpc_vector([row], 5)
            if "agentId" in req:
                self.assertIn(req["agentId"], ("rp5l-absent", missing.ABSENT_UUID, "  "))
            self.assertFalse(req.get("terminalIds"))
        with self.assertRaisesRegex(matrix.MatrixError, "Agent controls"):
            matrix.capture_ws_trace("invalid", self.vector)
        for field, value in (("agentId", "not-reviewed"), ("text", "other"), ("attachments", [])):
            changed = deepcopy(self.vector)
            changed[2]["message"][field] = value
            with self.assertRaisesRegex(matrix.MatrixError, "Agent controls"):
                matrix._validate_rpc_vector(changed, 5)
            with self.assertRaisesRegex(matrix.MatrixError, "Agent controls"):
                matrix.capture_ws_trace("invalid", [matrix._probe_hello(""), *changed], isolated=True)

    def test_activity_frame_requires_exact_content_position_and_runtime_types(self):
        event = deepcopy(responses(self.node)["mode"]["events_before"][0])
        body = event["message"]["payload"]
        body.update(id=missing.ABSENT_UUID, timestamp="2026-01-01T00:00:00.001Z")
        window = missing.ActivityWindow("mode")
        window.observe(event)
        self.assertEqual(window.events, responses(self.node)["mode"]["events_before"])
        with self.assertRaises(ValueError):
            window.observe(event)
        with self.assertRaises(ValueError):
            missing.ActivityWindow("thinking-clear").observe(event)
        for patch in ({"id": "not-a-uuid"}, {"type": "info"}, {"requestId": "mode"}, {"content": "unexpected"},
                      {"timestamp": "2026-02-30T00:00:00.001Z"}, {"timestamp": 1}):
            changed = deepcopy(event)
            changed["message"]["payload"].update(patch)
            with self.assertRaises(ValueError):
                missing.ActivityWindow("mode").observe(changed)

    def test_replay_rejects_missing_or_reassigned_activity_and_wrong_reply_identity(self):
        matrix._check_rpc_capture(self.node, self.vector, "node")
        saved = responses(self.node)
        self.assertEqual({k for k, r in saved.items() if r.get("events_before")}, set(missing.BEFORE))
        self.assertEqual({k for k, r in saved.items() if r.get("events_after")}, set(missing.AFTER))
        for mutate in (
            lambda r: r["mode"].update(events_before=[]),
            lambda r: r["after-edits"].update(events_before=r["refresh"].pop("events_after")),
            lambda r: r["archive"].update(events_after=r["archive-uuid"]["events_after"]),
            lambda r: r["send"]["message"]["message"]["payload"].update(accepted=True),
            lambda r: r["send"]["message"]["message"].update(type="agent_deleted"),
            lambda r: r["send"]["message"]["message"]["payload"].update(accepted=0),
            lambda r: r["send"]["message"]["message"]["payload"].update(deliveryStatus="queued"),
            lambda r: r["send"]["message"]["message"].update(type="rpc_error", payload={
                "requestId": "send", "requestType": missing.SEND, "code": "MISSING", "error": "Agent not found",
                "accepted": True}),
            lambda r: r["refresh"]["message"]["message"].pop("type"),
            lambda r: r["delete"]["message"]["message"].update(type="delete_agent_response"),
            lambda r: r["delete"]["message"]["message"]["payload"].update(agentId=missing.ABSENT_UUID),
            lambda r: r["before"]["message"]["message"]["payload"].update(agent={}),
            lambda r: r["after-delete"]["message"]["message"]["payload"].pop("agent"),
        ):
            changed = deepcopy(self.node)
            mutate(responses(changed))
            with self.assertRaises(matrix.MatrixError):
                matrix._check_rpc_capture(changed, self.vector, "node")


if __name__ == "__main__":
    unittest.main()
