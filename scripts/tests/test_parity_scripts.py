"""Workspace script list WS: only exact isolated reads and stopped public projections."""
from copy import deepcopy
from pathlib import Path
import tempfile
import unittest

from scripts.parity import matrix as m, script_behavior as s

BASE = Path(m.__file__).parent


class ScriptRpcTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.requests = m._load_json(BASE / "requests/scripts.json")
        cls.traces = {side: m._load_json(BASE / f"traces/{side}-scripts.json") for side in ("node", "rust")}
        cls.report = m.build_rpc_report(BASE / "traces")
        cls.items = {r["request_id"]: r for r in cls.report["items"] if r["suite"] == s.SUITE}

    def test_only_the_complete_seeded_list_vector_is_allowed(self):
        self.assertTrue(s.reviewed(self.requests))
        self.assertEqual([r["message"]["workspaceId"] for r in self.requests],
                         ["A1", "A2", "B1", "BG", "AR", "rp5l-absent", "A1"])
        self.assertEqual({r["message"]["type"] for r in self.requests}, {s.LIST})
        m._validate_rpc_vector(self.requests, 5)
        with self.assertRaisesRegex(m.MatrixError, "script probes"):
            m.capture_ws_trace("invalid", self.requests)
        with self.assertRaisesRegex(m.MatrixError, "script probe hello"):
            m.capture_ws_trace("invalid", [m._probe_hello("unused", owned=True), *self.requests], isolated=True)
        for method in (s.LIST, "start_workspace_script_request", "workspace.script.start.request",
                       "workspace.script.stop.request", "workspace.script.tunnel.open.request",
                       "workspace.script.tunnel.close.request"):
            changed = deepcopy(self.requests)
            changed[0]["message"].update(type=method, workspaceId="foreign")
            with self.assertRaisesRegex(m.MatrixError, "isolated scripts"):
                m._validate_rpc_vector(changed, 5)
            for query in (changed[0], changed[0]["message"]):
                with self.assertRaisesRegex(m.MatrixError, "script probes"):
                    m.capture_ws_trace("invalid", [query])
        with self.assertRaisesRegex(m.MatrixError, "isolated scripts"):
            m._validate_rpc_vector(self.requests[:-1], 5)

    def test_fixture_is_only_stopped_declarations_and_empty_directories(self):
        for kind, suffix in (("Node", "node-home/.paseo"), ("Rust", "rust-home")):
            with tempfile.TemporaryDirectory(prefix="rp5l-script-seed-") as tmp:
                root = Path(tmp)
                path = s.prepare(root, root / suffix, kind)
                self.assertEqual(m._sha256(path), s.seed()["config_sha256"])
                self.assertEqual([p for p in (root / "registry").rglob("*") if p.is_file()], [path])
                config = m._load_json(path)
                self.assertEqual(list(config), ["scripts"])
                self.assertEqual(list(config["scripts"]), ["task10", "task2"])
                for entry in config["scripts"].values():
                    self.assertEqual(entry["command"], "./rp5l-disabled")
                    self.assertFalse((path.parent / entry["command"]).exists())

    def test_feature_advertisement_is_separate_from_list_outcome(self):
        evidence = next(row for row in self.report["suites"] if row["name"] == s.SUITE)
        self.assertEqual(evidence["script_seed"], s.seed())
        self.assertEqual(evidence["management_gate"], {"upstream": {"workspaceScriptManagement": True}, "rust": {}})
        for name in ("empty", "other", "background", "archived"):
            row = self.items[name]
            self.assertEqual(row["status"], "match")
            self.assertEqual(row["upstream"], row["rust"])
            self.assertEqual(row["upstream"], {"response_type": s.REPLY, "scripts": [],
                             "workspaceId": row["request_fields"]["workspaceId"], "error_fields": {"error": None}})
        missing = self.items["absent"]
        self.assertEqual(missing["changes"], [{"path": "/message/message/payload/error", "status": "changed"}])
        self.assertEqual(missing["upstream"]["error_fields"], {"error": "Workspace not found: rp5l-absent"})
        self.assertEqual(missing["rust"]["error_fields"], {"error": None})
        self.assertEqual(missing["upstream"]["scripts"], [])

    def test_configured_snapshot_order_nullable_fields_and_repeat(self):
        self.assertEqual(len(self.items), 7)
        repairs = {r["item_id"]: r for r in self.report["repairs"] if r["item_id"].startswith("rpc:scripts:")}
        self.assertEqual(set(repairs), {"rpc:scripts:" + key for key in ("configured", "absent", "after")})
        for repair in repairs.values():
            self.assertIn("crates/paseo-daemon/src/workspace_scripts/mod.rs", repair["targets"])
        for name in ("configured", "after"):
            row = self.items[name]
            self.assertEqual(row["status"], "changed")
            self.assertEqual(row["rust"]["scripts"], [])
            scripts = row["upstream"]["scripts"]
            self.assertEqual([(x["scriptName"], x["type"], x["port"]) for x in scripts],
                             [("task2", "service", 43210), ("task10", "script", None)])
            for entry in scripts:
                self.assertEqual(entry["hostname"], entry["scriptName"])
                self.assertEqual(entry["lifecycle"], "stopped")
                for field in ("terminalId", "exitCode", "health", "localProxyUrl", "publicProxyUrl", "proxyUrl", "tunnel"):
                    self.assertIsNone(entry[field])
            self.assertEqual(row["changes"], [{"path": f"/message/message/payload/scripts/{idx}", "status": "missing"}
                                              for idx in range(2)])
        self.assertEqual(self.items["configured"]["upstream"], self.items["after"]["upstream"])

    def test_replay_rejects_crossed_id_projection_gate_and_unmarked_records(self):
        for mutate in (lambda t: t.pop("script_seed"), lambda t: t["script_seed"].update(config="A2"),
                       lambda t: t["records"][1]["message"]["message"]["payload"]["features"].pop(s.FEATURE),
                       lambda t: t["records"][3]["message"]["message"]["payload"].update(workspaceId="BG"),
                       lambda t: t["records"][3]["message"]["message"]["payload"]["scripts"].reverse(),
                       lambda t: t["records"][3]["message"]["message"]["payload"]["scripts"][0].update(port=43210.0),
                       lambda t: t["records"][5]["message"]["message"]["payload"].pop("error"),
                       lambda t: t["records"][13]["message"]["message"]["payload"].update(error=None)):
            trace = deepcopy(self.traces["node"])
            mutate(trace)
            with self.assertRaisesRegex(m.MatrixError, "script"):
                m._check_rpc_capture(trace, self.requests, "node")
        trace = deepcopy(self.traces["rust"])
        trace["records"][3]["message"]["message"]["payload"].update(scripts=s.SNAPSHOT)
        with self.assertRaisesRegex(m.MatrixError, "script"):
            m._check_rpc_capture(trace, self.requests, "rust")
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "trace.json"
            trace.pop("script_seed")
            for data in (trace, trace["records"]):
                m._write_json(path, data)
                with self.assertRaisesRegex(m.MatrixError, "missing script seed"):
                    m._read_trace(path)
