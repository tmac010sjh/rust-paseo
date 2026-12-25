"""Empty Host directory: distinguish observation from an ordinary snapshot."""
from copy import deepcopy
from pathlib import Path
import tempfile
import unittest

from scripts.parity import matrix as m

BASE = Path(m.__file__).parent


class HostDirectoryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.vector = m._load_json(BASE / "requests/hosts.json")
        cls.node = m._load_json(BASE / "traces/node-hosts.json")
        cls.rust = m._load_json(BASE / "traces/rust-hosts.json")

    def test_only_fixed_isolated_read_requests(self):
        self.assertTrue(m.hosts.reviewed(self.vector))
        m._validate_rpc_vector(self.vector, 5)
        for method in ("hosts.add.request", "hosts.remove.request", "hosts.route.open.request",
                       "hosts.link.ack.request", m.hosts.LIST):
            for observe in (1, False):
                altered = deepcopy(self.vector)
                altered[2]["message"].update(type=method, observe=observe)
                with self.assertRaisesRegex(m.MatrixError, "isolated Hosts"):
                    m._validate_rpc_vector(altered, 5)
        with self.assertRaisesRegex(m.MatrixError, "Host probes"):
            m.capture_ws_trace("not-an-endpoint", self.vector)
        with self.assertRaisesRegex(m.MatrixError, "Host probes"):
            m.capture_ws_trace("not-an-endpoint", [m._probe_hello("unused"), *self.vector[:1]], isolated=True)

    def test_snapshot_controls_observe_twice_then_read_back(self):
        report = m.build_rpc_report(BASE / "traces")
        items = {i["request_id"]: i for i in report["items"] if i["suite"] == "hosts"}
        self.assertEqual(list(items), ["default", "off", "on", "again", "after-off", "after"])
        for name in ("default", "off", "after-off", "after"):
            item = items[name]
            self.assertEqual(item["status"], "match")
            self.assertEqual(item["upstream"], item["rust"])
            self.assertEqual(item["rust"]["directory"], {"hosts": [], "self": {
                "label": m.hosts.LABEL, "serverId": m.hosts.SERVER}})
            self.assertNotIn("subscriptionId", item["rust"])
        for i, name in enumerate(("on", "again"), 1):
            item = items[name]
            self.assertEqual(item["status"], "unsupported")
            self.assertEqual(item["upstream"]["subscriptionId"], f"<host-subscription:{i}>")
            self.assertEqual(item["upstream"]["directory"], items["default"]["upstream"]["directory"])
            self.assertEqual(item["rust"]["error_fields"], {
                "code": "UNSUPPORTED_REQUEST", "error": m.hosts.UNSUPPORTED})
            repair = next(r for r in report["repairs"] if r["item_id"] == item["id"])
            self.assertIn("observe:true", repair["action"])
            self.assertIn("crates/paseo-daemon/src/hosts.rs", repair["targets"])
        coverage = m._load_json(BASE / "coverage-report.json")
        self.assertEqual(coverage["interfaces"]["ws:hosts.list.request"]["sample_results"],
                         {"match": 4, "unsupported": 2})

    def test_reject_foreign_identity_extra_host_and_subscription_drift(self):
        for index, mutate in (
            (1, lambda p: p.update(serverId="other")),
            (3, lambda p: p["directory"]["self"].update(label="foreign")),
            (5, lambda p: p.update(subscriptionId=None)),
            (7, lambda p: p.pop("subscriptionId")),
            (9, lambda p: p.update(subscriptionId="<host-subscription:1>")),
            (11, lambda p: p["directory"]["hosts"].append({})),
            (13, lambda p: p["directory"]["self"].update(serverId="other")),
        ):
            trace = deepcopy(self.node)
            mutate(trace["records"][index]["message"]["message"]["payload"])
            with self.subTest(index=index), self.assertRaisesRegex(m.MatrixError, "Host evidence"):
                m._check_rpc_capture(trace, self.vector, "node")
        trace = deepcopy(self.rust)
        trace["records"][7]["message"]["message"]["payload"]["code"] = "INVALID_REQUEST"
        with self.assertRaisesRegex(m.MatrixError, "Host evidence"):
            m._check_rpc_capture(trace, self.vector, "rust")

    def test_read_trace_requires_marker_and_complete_sequence(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "hosts.json"
            for side in (self.node, self.rust):
                trace = deepcopy(side)
                trace.pop("host_vector")
                for value in (trace, trace["records"]):
                    m._write_json(path, value)
                    with self.assertRaisesRegex(m.MatrixError, "Host vector"):
                        m._read_trace(path)
                trace = deepcopy(side)
                trace["records"][4]["message"]["message"].pop("observe")
                m._write_json(path, trace)
                with self.assertRaisesRegex(m.MatrixError, "reviewed vector"):
                    m._read_trace(path)
