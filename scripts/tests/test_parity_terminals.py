"""Empty terminal collection, capture and stream responses on both CLI hello profiles."""
from copy import deepcopy
from pathlib import Path
import tempfile
import unittest

from scripts.parity import matrix as m, terminal_behavior as t

BASE = Path(m.__file__).parent


class TerminalParityTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.vectors = {s: m._load_json(BASE / f"requests/{s}.json") for s in t.VECTORS}
        cls.traces = {(s, side): m._load_json(BASE / f"traces/{side}-{s}.json")
                      for s in t.VECTORS for side in ("node", "rust")}
        cls.report = m.build_rpc_report(BASE / "traces")
        cls.items = {i["request_id"]: i for i in cls.report["items"] if i["suite"] in t.VECTORS}

    def test_only_complete_read_only_vectors_on_isolated_peers(self):
        for suite, vector in self.vectors.items():
            self.assertEqual(t.reviewed(vector), suite)
            m._validate_rpc_vector(vector, 5)
            self.assertEqual({r["message"]["type"] for r in vector}, {t.LIST, t.WATCH, t.CAPTURE, t.STREAM})
            with self.assertRaisesRegex(m.MatrixError, "terminal probes"):
                m.capture_ws_trace("not-an-endpoint", vector)
            with self.assertRaisesRegex(m.MatrixError, "terminal probe hello"):
                m.capture_ws_trace("not-an-endpoint", [m._probe_hello("unused", owned=suite != t.OWNED), *vector],
                                   isolated=True)
            with self.assertRaisesRegex(m.MatrixError, "isolated terminals"):
                m._validate_rpc_vector(vector[:-1], 5)
            for method in ("create_terminal_request", "kill_terminal_request", "terminal_input", "terminal.rename.request",
                           "unsubscribe_terminal_request", "unsubscribe_terminals_request", t.LIST):
                changed = deepcopy(vector)
                changed[0]["message"].update(type=method, cwd="/unreviewed")
                with self.assertRaisesRegex(m.MatrixError, "isolated terminals"):
                    m._validate_rpc_vector(changed, 5)
                with self.assertRaisesRegex(m.MatrixError, "terminal probes"):
                    m.capture_ws_trace("not-an-endpoint", [changed[0]["message"]])

    def test_empty_capture_is_not_a_stream_ack_or_a_directory_failure(self):
        self.assertEqual(len(self.items), 50)
        for prefix in ("", "owned-"):
            for suffix in ("default", "ansi", "range", "tail"):
                item = self.items[prefix + "capture-" + suffix]
                self.assertEqual(item["status"], "match")
                self.assertEqual(item["upstream"], {"response_type": "capture_terminal_response", "lines": [],
                                 "totalLines": 0, "terminalId": "rp5l-terminal", "error_fields": {}})
            for suffix in ("default", "live", "visible", "full"):
                item = self.items[prefix + "stream-" + suffix]
                self.assertEqual(item["status"], "match")
                self.assertEqual(item["rust"], {"response_type": "subscribe_terminal_response",
                                 "terminalId": "rp5l-terminal", "error_fields": {"error": "Terminal not found"}})
            for suffix in ("all", "after"):
                item = self.items[prefix + "list-" + suffix]
                self.assertEqual(item["status"], "match")
                self.assertEqual(item["rust"], {"response_type": "list_terminals_response", "terminals": [],
                                               "error_fields": {}})

    def test_filters_empty_cwd_workspace_precedence_and_repair_links(self):
        directory_errors = {prefix + case for prefix in ("", "owned-") for case in (
            "list-blank", "list-missing", "watch-blank", "watch-missing", "watch-blank-workspace", "watch-missing-workspace")}
        blank = {"list-blank-workspace", "owned-list-blank-workspace"}
        legacy = {"watch-workspace", "watch-cwd-workspace"}
        changed = {k for k, item in self.items.items() if item["status"] == "changed"}
        self.assertEqual(changed, directory_errors | blank | legacy)
        repairs = {row["item_id"]: row for row in self.report["repairs"]}
        for name in changed:
            item = self.items[name]
            self.assertEqual(item["upstream"]["terminals"], [])
            repair = repairs[item["id"]]
            self.assertIn("crates/paseo-daemon/src/terminal_collections.rs", repair["targets"])
            self.assertIn("crates/paseo-daemon/tests/terminal_dispatch.rs", repair["targets"])
            if name in directory_errors:
                self.assertEqual(item["rust"], {"response_type": "rpc_error", "error_fields": {
                    "code": "NOT_FOUND", "error": "Directory not found"}})
                self.assertIn("Query::parse", repair["action"])
            else:
                field = "cwd" if name in blank else "workspaceId"
                self.assertEqual(item["changes"], [{"path": "/message/message/payload/" + field, "status": "extra"}])
                self.assertEqual(item["rust"][field], item["request_fields"][field])
                self.assertIn("Query::snapshot" if name in blank else "legacyMessage", repair["action"])
        for prefix in ("", "owned-"):
            self.assertEqual(self.items[prefix + "list-missing-workspace"]["status"], "match")
            self.assertNotIn("cwd", self.items[prefix + "list-blank"]["upstream"])
            self.assertEqual(self.items[prefix + "watch-blank"]["upstream"]["cwd"], "")
        coverage = m._load_json(BASE / "coverage-report.json")
        for method, results in ((t.LIST, {"changed": 6, "match": 12}), (t.WATCH, {"changed": 10, "match": 6}),
                                (t.CAPTURE, {"match": 8}), (t.STREAM, {"match": 8})):
            self.assertEqual(coverage["interfaces"]["ws:" + method]["sample_results"], results)
        self.assertEqual({i for i in coverage["observed_codes"]["NOT_FOUND"]["rust"]["payload.code"]
                          if i.startswith("rpc:terminals")}, {self.items[k]["id"] for k in directory_errors})

    def test_capability_effect_compares_identical_requests_and_uses_per_request_aliases(self):
        evidence = next(s for s in self.report["suites"] if s["name"] == t.OWNED)
        self.assertEqual(evidence["client_capabilities"], {"owned_subscriptions": True})
        effects = evidence["changes_vs_legacy"]
        self.assertEqual(set(effects["upstream"]), {k for k in self.items if k.startswith("watch-")})
        self.assertEqual(set(effects["rust"]), {"watch-all", "watch-cwd", "watch-workspace", "watch-cwd-workspace"})
        for side, delta in effects.items():
            for key, fields in delta.items():
                names = ["subscriptionId"]
                if side == "upstream" and key.endswith("workspace"):
                    names.append("workspaceId")
                self.assertEqual(fields, [{"path": "/message/message/payload/" + name, "status": "extra"} for name in names])
                observed = self.items["owned-" + key][side]
                self.assertEqual(observed["subscriptionId"], f"<terminal-subscription:{key}>")
                self.assertEqual(observed["response_type"], "terminals_changed")
        legacy = self.traces[t.LEGACY, "node"]["records"]
        owned = deepcopy(self.traces[t.OWNED, "node"]["records"])
        owned[2]["message"]["message"]["cwd"] = "."
        with self.assertRaisesRegex(ValueError, "repeat the control"):
            t.capability_effect(legacy, owned, m._trace_changes)
        with self.assertRaisesRegex(ValueError, "length"):
            t.capability_effect(legacy, owned[:-2], m._trace_changes)

    def test_live_aliases_reject_reuse_blank_or_previously_normalized_ids(self):
        trace = self.traces[t.OWNED, "node"]["records"]
        issued = set()
        for name, value in (("watch-all", "id-one"), ("watch-cwd", "id-two")):
            idx = self.items["owned-" + name]["response_index"]
            req, reply = [row["message"]["message"] for row in deepcopy(trace[idx-1:idx+1])]
            for bad in (None, " ", "<redacted>", *issued):
                reply["payload"]["subscriptionId"] = bad
                with self.assertRaisesRegex(ValueError, "subscription"):
                    t._directory(req, reply, "node", True, issued, True)
            reply["payload"]["subscriptionId"] = value
            t._directory(req, reply, "node", True, issued, True)
            self.assertEqual(reply["payload"]["subscriptionId"], f"<terminal-subscription:{name}>")

    def test_replay_rejects_spliced_ids_unknown_fields_and_false_zero(self):
        for side, name, fields in (
            ("node", "capture-default", {"totalLines": False}), ("rust", "capture-ansi", {"lines": ["unexpected"]}),
            ("node", "stream-live", {"slot": 0}), ("rust", "stream-visible", {"terminalId": "other"}),
            ("node", "watch-workspace", {"workspaceId": "rp5l-workspace"}), ("node", "watch-all", {"terminals": [{}]}),
            ("node", "owned-watch-all", {"subscriptionId": "<terminal-subscription:watch-cwd>"}),
            ("rust", "owned-watch-workspace", {"workspaceId": None}), ("rust", "list-blank", {"code": "OTHER"}),
            ("node", "list-after", {"cwd": ""}), ("rust", "owned-watch-cwd", {"requestId": "owned-watch-all"}),
        ):
            item = self.items[name]
            suite = item["suite"]
            trace = deepcopy(self.traces[suite, side])
            trace["records"][item["response_index"]]["message"]["message"]["payload"].update(fields)
            with self.subTest(name=name), self.assertRaises(m.MatrixError):
                m._check_rpc_capture(trace, self.vectors[suite], side)

    def test_replay_requires_correct_marker_hello_and_peer_build(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for path in (BASE / "traces").glob("*.json"):
                if path.name != "rust-terminals-owned.json":
                    (root / path.name).symlink_to(path)
            path = root / "rust-terminals-owned.json"
            for mutate in (lambda x: x.pop("terminal_owned_vector"),
                           lambda x: x.update(terminal_vector=t.VECTORS[t.LEGACY]),
                           lambda x: x["records"][0]["message"].pop("capabilities")):
                value = deepcopy(self.traces[t.OWNED, "rust"])
                mutate(value)
                for data in (value, value["records"]):
                    m._write_json(path, data)
                    with self.assertRaises(m.MatrixError):
                        m._read_trace(path)
            m._write_json(path, {**self.traces[t.OWNED, "rust"], "binary_sha256": "0" * 64})
            with self.assertRaisesRegex(m.MatrixError, "same Rust build"):
                m.build_rpc_report(root)
