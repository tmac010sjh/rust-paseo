"""Usage RPCs on empty, source-free servers. Never collect a report or refresh an account."""
from copy import deepcopy
from pathlib import Path
import socket
import tempfile
import unittest

from scripts.parity import matrix as m, usage_behavior as u

BASE = Path(m.__file__).parent


class UsageRpcTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.requests = m._load_json(BASE / "requests/usage.json")
        cls.traces = {side: m._load_json(BASE / f"traces/{side}-usage.json") for side in ("node", "rust")}
        cls.report = m.build_rpc_report(BASE / "traces")
        cls.items = {r["request_id"]: r for r in cls.report["items"] if r["suite"] == u.SUITE}

    def test_no_refresh_no_unpinned_or_generic_endpoint_reads(self):
        self.assertTrue(u.reviewed(self.requests))
        self.assertEqual({q["message"]["type"] for q in self.requests}, {u.LIST, u.LEGACY})
        self.assertTrue(all(q["message"].get("forceRefresh", False) is False for q in self.requests))
        m._validate_rpc_vector(self.requests, 5)
        with self.assertRaisesRegex(m.MatrixError, "usage probes"):
            m.capture_ws_trace("invalid", self.requests)
        with self.assertRaisesRegex(m.MatrixError, "usage probe hello"):
            m.capture_ws_trace("invalid", [m._probe_hello("unused", owned=True), *self.requests], isolated=True)
        for fields in ({"forceRefresh": True}, {"forceRefresh": 0}, {"agentId": "foreign"},
                       {"reportIds": ["foreign"]}, {"type": "usage.refresh.request"}):
            changed = deepcopy(self.requests)
            changed[2]["message"].update(fields)
            with self.assertRaisesRegex(m.MatrixError, "isolated usage"):
                m._validate_rpc_vector(changed, 5)
            with self.assertRaisesRegex(m.MatrixError, "usage probes"):
                m.capture_ws_trace("invalid", [m._probe_hello("unused"), *changed], isolated=True)
        for request in self.requests[:2]:
            with self.assertRaisesRegex(m.MatrixError, "isolated usage"):
                m._validate_rpc_vector([request], 5)
            with self.assertRaisesRegex(m.MatrixError, "usage probes"):
                m.capture_ws_trace("invalid", [request["message"]])

    def test_server_gate_and_legacy_snapshot_are_not_completion_frames(self):
        suite = next(s for s in self.report["suites"] if s["name"] == u.SUITE)
        self.assertEqual(suite["usage_features"], {"upstream": {"usageSources": True, "usageReportUpdates": True,
                         "usageSetting": True, "providerUsageList": True}, "rust": {}})
        for name in ("legacy", "legacy-after"):
            self.assertEqual(self.items[name]["upstream"], {"response_type": u.LEGACY_REPLY,
                             "fetchedAt": "<iso-utc-millis>", "providers": [], "error_fields": {}})
        repairs = {r["item_id"]: r for r in self.report["repairs"] if r["item_id"].startswith("rpc:usage:")}
        self.assertEqual(len(repairs), 17)
        for row in self.items.values():
            self.assertEqual(row["status"], "changed")
            self.assertEqual(row["rust"], {"response_type": "rpc_error", "error_fields": {
                "code": "INVALID_REQUEST", "error": "Invalid session request"}})
            self.assertIn("crates/paseo-protocol/src/generated.rs", repairs[row["id"]]["targets"])
        self.assertIn("互斥", repairs["rpc:usage:conflict-empty"]["action"])
        self.assertIn("fetchedAt", repairs["rpc:usage:legacy"]["action"])

    def test_silent_unknown_report_vs_missing_agent_and_precedence(self):
        self.assertEqual(self.items["default"]["request_fields"], {})
        self.assertEqual(self.items["no-refresh"]["request_fields"], {"forceRefresh": False})
        self.assertEqual(self.items["conflict-empty"]["request_fields"], {"agentId": "", "reportIds": []})
        self.assertEqual(self.items["duplicates"]["request_fields"], {"reportIds": ["rp5l-report"] * 2})
        errors = {"agent": "Unknown agent: rp5l-absent", "agent-no-refresh": "Unknown agent: rp5l-absent",
                  "agent-blank": "Unknown agent: ", "agent-other": "Unknown agent: rp5l-other",
                  "conflict": "agentId and reportIds cannot be combined",
                  "conflict-empty": "agentId and reportIds cannot be combined"}
        rows = {k: r for k, r in self.items.items() if r["method"] == u.LIST}
        self.assertEqual(len(rows), 15)
        for key, row in rows.items():
            self.assertEqual(row["upstream"], {"response_type": u.REPLY, "updates_before_completion": 0,
                "reports_field_present": False, "error_fields": {"error": errors.get(key)}})

    def test_live_and_saved_evidence_rejects_unreviewed_payloads_and_unmarked_reads(self):
        for mutate in (lambda t: t.pop("usage_vector"), lambda t: t.update(usage_vector=""),
                       lambda t: t["records"][1]["message"]["message"]["payload"]["features"].update(usageSources=1),
                       lambda t: t["records"][3]["message"]["message"]["payload"].update(providers=[{}]),
                       lambda t: t["records"][3]["message"]["message"]["payload"].update(fetchedAt=None),
                       lambda t: t["records"][5]["message"]["message"]["payload"].update(reports=[]),
                       lambda t: t["records"][5]["message"]["message"]["payload"].pop("error"),
                       lambda t: t["records"][5]["message"]["message"].update(type="usage.list_reports.update"),
                       lambda t: t["records"][5].update(events_before=[])):
            trace = deepcopy(self.traces["node"])
            mutate(trace)
            with self.assertRaises(m.MatrixError):
                m._check_rpc_capture(trace, self.requests, "node")
        for stamp in ("2026-02-30T00:00:00.000Z", "2026-01-02T00:00:00Z", u.UTC):
            records = deepcopy(self.traces["node"]["records"])
            info = records[1]["message"]["message"]["payload"]
            info.update(serverId="test", hostname=socket.gethostname(), sourceId="test")
            records[3]["message"]["message"]["payload"]["fetchedAt"] = stamp
            records[-1]["message"]["message"]["payload"]["fetchedAt"] = "2026-01-02T00:00:00.000Z"
            with self.assertRaises(ValueError):
                u.check(records, "node", live=True)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "trace.json"
            trace = deepcopy(self.traces["rust"])
            trace.pop("usage_vector")
            for data in (trace, trace["records"]):
                m._write_json(path, data)
                with self.assertRaisesRegex(m.MatrixError, "missing usage vector"):
                    m._read_trace(path)
