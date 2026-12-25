"""Status CLI: preserve PID vs config semantics and do not expand the WS denominator."""
import copy
import json
from pathlib import Path
import subprocess
import sys
import unittest

BASE = Path(__file__).resolve().parents[1] / "parity"
sys.path.insert(0, str(BASE.parents[1]))
try:
    from scripts.parity import status_cli as s, matrix as m
finally:
    sys.path.pop(0)


class StatusCliTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.traces = {side: m._load_json(BASE / f"traces/{side}-cli-status.json") for side in s.lists.SIDES}
        cls.report = s.replay(cls.traces)
        cls.items = {i["id"]: i for i in cls.report["items"]}
        cls.packages = m._load_json(BASE / "contracts.json")["upstream"]["packages"]

    def test_replay_checked_fields_and_repairs(self):
        self.assertEqual(m._json_dump(self.report), (BASE / "cli-status-report.json").read_text())
        self.assertEqual(self.report["summary"], {"cases": 34, "repair_groups": 4,
            "results": {"match": 8, "fields_changed": 20, "diagnostic_only": 6},
            "differences_by_path": {"/exit": 6, "/format": 6, "/result/configuredListen": 12,
                                    "/result/logPath": 2, "/result/terminalCleanupUnconfirmed": 16}})
        self.assertCountEqual([i["id"] for i in self.items.values() if i["category"] != "match"],
                              [k for r in self.report["repairs"] for k in r["item_ids"]])
        self.assertNotRegex(m._json_dump(self.report), r"/home/|rp5l-status-|127\.0\.0\.1:|\.sock|local-credential")
        self.assertNotIn("includeProviders", s.CONTROL["message"])
        self.assertIs(m._load_json(BASE / "requests/daemon-status.json")[0]["message"]["includeProviders"], False)

    def test_live_local_and_explicit_endpoints_have_different_field_sets(self):
        for path in ("status", "daemon.status"):
            for variant in ("json", "json-last", "format", "format-last"):
                local = self.items[f"cli-case:{path}:home-{variant}"]
                remote = self.items[f"cli-case:{path}:host-{variant}"]
                for key in ("upstream", "rust"):
                    home, host = local[key]["result"], remote[key]["result"]
                    self.assertEqual(home["listen"], host["host"])
                    self.assertEqual(home["pid"], host["workerPid"])
                    self.assertEqual(home["serverId"], host["serverId"])
                    self.assertNotIn("configuredListen", host)
                    self.assertNotIn("pid", host)
                self.assertEqual(remote["upstream"]["result"]["terminalCleanupUnconfirmed"], [])
                self.assertNotIn("terminalCleanupUnconfirmed", remote["rust"]["result"])
                self.assertEqual(remote["changes"], [{"path": "/result/terminalCleanupUnconfirmed", "status": "missing"}])

    def test_stopped_report_does_not_treat_config_as_an_active_listener(self):
        for path in ("status", "daemon.status"):
            for mode in ("stopped", "configured"):
                case = self.items[f"cli-case:{path}:{mode}"]
                for key in ("upstream", "rust"):
                    data = case[key]["result"]
                    self.assertEqual(data["connectedDaemon"], "not_probed")
                    for field in ("pid", "listen", "startedAt", "hostname"):
                        self.assertIsNone(data[field])
                self.assertEqual(case["upstream"]["result"]["configuredListen"],
                                 "<default>" if mode == "stopped" else "<socket>")
                self.assertEqual(case["rust"]["result"]["configuredListen"], "<zero>")
                self.assertEqual(case["upstream"]["result"]["logPath"],
                                 "<default-log>" if mode == "stopped" else "<custom-log>")

    def test_host_results_are_empty_lists_not_connection_errors(self):
        for case in s.cases():
            item = self.items[case["id"]]
            if case["variant"] == "bad-format":
                self.assertEqual([item[k]["exit"] for k in ("upstream", "rust")], [1, 2])
                with self.assertRaises(m.MatrixError):
                    s.observe(case, subprocess.CompletedProcess([], 1, "", "Connection failed"), BASE, {}, "node")
            elif case["path"] == "host.ls":
                self.assertEqual(item["category"], "match")
                self.assertEqual(item["upstream"]["result"], [])
                with self.assertRaises(m.MatrixError):
                    s.observe(case, subprocess.CompletedProcess([], 0, '[{"unreviewed":true}]', ""), BASE, {}, "node")

    def test_wrong_live_worker_cannot_be_aliased_away(self):
        case = next(c for c in s.cases() if c["target"] == "host")
        values = {"<endpoint>": "test-endpoint", "<pid>": 345, "<node>": "test-node", "<server>": "test-server",
                  "<worker-list>": [{"available": True}], "<disabled>": {"enabled": False}, "<unavailable>": {}}
        raw = {k: values.get(v, v) if isinstance(v, str) else v for k, v in s.template(case).items()}
        for key, other in (("workerPid", 346), ("serverId", "<server>"), ("host", "another"), ("providers", []),
                           ("relay", {"enabled": 0}), ("daemonNode", "wrong")):
            result = subprocess.CompletedProcess([], 0, json.dumps({**raw, key: other}), "")
            with self.assertRaises(m.MatrixError):
                s.observe(case, result, BASE, values, "node")

    def test_replay_checks_types_sources_missing_and_null(self):
        for mutate in (lambda t: t["records"].pop(), lambda t: t["records"].reverse(),
                       lambda t: t["records"][0]["result"].update(desktopManaged=0),
                       lambda t: t["records"][0]["result"].update(unreviewed=True),
                       lambda t: t["records"][0]["result"].pop("terminalCleanupUnconfirmed"),
                       lambda t: t["records"][0].update(exit=False), lambda t: t["source"].update(side="rust")):
            t = copy.deepcopy(self.traces["node"])
            mutate(t)
            with self.assertRaises(m.MatrixError):
                s.check_trace(t, "node", self.packages)
        pair = copy.deepcopy(self.traces)
        pair["rust"]["records"][0]["result"]["terminalCleanupUnconfirmed"] = None
        self.assertIn({"path": "/result/terminalCleanupUnconfirmed", "status": "changed"},
                      s.replay(pair)["items"][0]["changes"])
