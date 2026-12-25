"""script ls: real handler audit, exact workspace selection and replay integrity."""
from collections import Counter
from copy import deepcopy
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

from scripts.parity import script_cli as s

m = s.m
BASE = Path(m.__file__).parent


class ScriptCliTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.traces = {side: m._load_json(BASE / f"traces/{side}-cli-scripts.json") for side in s.SIDES}
        cls.report = s.replay(cls.traces)
        cls.items = {(r["target"], r["variant"]): r for r in cls.report["items"]}

    def test_pinned_argv_seed_and_build_inputs(self):
        self.assertEqual(s.vector_hash(), s.REVIEWED)
        self.assertEqual(Counter(c["target"] for c in s.cases()), {"home": 25, "host": 25})
        for case in s.cases():
            self.assertEqual(case["path"], ["script", "ls"])
            self.assertTrue(all(a in ("--cwd", "--workspace") for a in case["args"][::2]))
        for args in ((Path("unused"), None), (None, Path("unused"))):
            with self.assertRaisesRegex(m.MatrixError, "both Rust build inputs"):
                s.capture(m.DEFAULT_UPSTREAM, *args)
        with self.assertRaisesRegex(m.MatrixError, "both captures"):
            s.replay({"node": self.traces["node"]})
        if os.getenv("PARITY_LIVE_NODE_CLI") == "1":
            self.assertEqual(s.capture(m.DEFAULT_UPSTREAM), {"node": self.traces["node"]})

    def test_real_worker_observes_both_handlers_and_parser_short_circuit(self):
        upstream = m.DEFAULT_UPSTREAM
        command = [shutil.which("node"), str(m._find_cli_bin(upstream))]
        with tempfile.TemporaryDirectory(prefix="rp5l-script-audit-") as tmp:
            root = Path(tmp)
            home = root / "node-home" / ".paseo"
            config = s.ws.prepare(root, home, "Node")
            worker = [*m._node_command(upstream, root), "--publish-scripts"]
            journal = root / "script-methods"
            with m._isolated_daemon("Node", root, home, worker) as (endpoint, env, pid):
                ctx = (home, endpoint, {**env, "PASEO_DISABLE_UPDATE_CHECK": "1"}, pid)
                for target, name in (("home", "normalized"), ("host", "absent-id-cwd"),
                                     ("home", "archived-cwd"), ("host", "missing-id")):
                    case = self.items[target, name]
                    before = journal.read_text()
                    result = s.cli.run_case(command, ctx, root / "project", case, case["args"])
                    after = journal.read_text()
                    self.assertTrue(after.startswith(before))
                    self.assertEqual(s.observe(case, "node", result, after[len(before):].splitlines(), root),
                                     case["upstream"])
            self.assertEqual(m._sha256(config), s.ws.seed()["config_sha256"])
            self.assertEqual(journal.read_text().splitlines()[::2], [m.workspace.LIST, s.LIST, s.LIST, m.workspace.LIST])
            self.assertNotIn(str(root), journal.read_text())
            self.assertNotIn("requestId", journal.read_text())

    def test_cwd_lookup_is_exact_and_blank_id_falls_back_to_directory(self):
        fetch = {"type": "fetch_workspaces_request", "sort": [{"key": "project_id", "direction": "asc"}],
                 "page": {"limit": 200}}
        for target in s.TARGETS:
            for name, path in (("default", "project"), ("blank-cwd", "project"), ("blank-id", "project"),
                               ("absent-cwd", "project/rp5l-absent"), ("parent", "registry/A"),
                               ("child", "registry/A/A1/child"), ("background-cwd", "registry/B/BG"),
                               ("archived-cwd", "registry/A/AR")):
                row = self.items[target, name]["upstream"]
                self.assertEqual((row["code"], row["exit"], row["inbound"]), ("WORKSPACE_NOT_FOUND", 1, [fetch]))
                self.assertEqual(row["message"], "No Paseo workspace found for <root>/" + path)
                self.assertIn("--workspace <workspace-id>", row["details"])
            for name in ("configured-cwd", "normalized", "blank-id-cwd", "last-blank", "empty-cwd", "repeat-cwd"):
                row = self.items[target, name]["upstream"]
                key = "A2" if name in ("empty-cwd", "repeat-cwd") else "A1"
                self.assertEqual(row["inbound"], [fetch, {"type": s.LIST, "workspaceId": key}])
                self.assertEqual(row["exit"], 0)

    def test_explicit_id_suppresses_search_and_distinguishes_empty_from_missing(self):
        for target in s.TARGETS:
            for name, key in (("configured-id", "A1"), ("id-cwd", "A1"), ("empty-id", "A2"), ("cwd-id", "A2"),
                              ("repeat-id", "A2"), ("background-id", "BG"), ("archived-id", "AR"),
                              ("absent-id", "rp5l-absent"), ("absent-id-cwd", "rp5l-absent")):
                node = self.items[target, name]["upstream"]
                self.assertEqual(node["inbound"], [{"type": s.LIST, "workspaceId": key}])
                if key == "rp5l-absent":
                    self.assertEqual((node["exit"], node["code"]), (1, "WORKSPACE_SCRIPT_LIST_FAILED"))
                    self.assertEqual(node["message"], "Failed to list workspace scripts: Workspace not found: rp5l-absent")
                    self.assertNotIn("details", node)
                else:
                    self.assertEqual((node["exit"], node["output"]), (0, s.SNAPSHOT if key == "A1" else []))
            for name in ("missing-id", "missing-cwd"):
                node = self.items[target, name]["upstream"]
                self.assertEqual((node["format"], node["exit"], node["inbound"]), ("commander", 1, []))

    def test_unsupported_is_not_an_argument_match_or_a_daemon_error(self):
        self.assertEqual(m._json_dump(self.report), (BASE / "cli-scripts-report.json").read_text())
        counts = {"configured": 12, "empty_list": 14, "directory_missing": 16, "id_missing": 4, "argument_error": 4}
        self.assertEqual(self.report["summary"], {
            "cases": 50, "repair_groups": 5, "results": {"unsupported": 50},
            "outcomes": {"node": counts, "rust": {"unsupported": 50}},
            "queries": {"node": {m.workspace.LIST: 28, s.LIST: 30}, "rust": {}},
            "node_controls": {side: {"home": 26, "host": 26} for side in s.SIDES}})
        for item in self.items.values():
            self.assertEqual(item["rust"], {"id": item["id"], "exit": 2, "format": "clap", "code": None,
                                            "outcome": "unsupported", "inbound": []})
        self.assertEqual({r["id"].split(":")[-1]: len(r["item_ids"]) for r in self.report["repairs"]}, counts)
        for repair in self.report["repairs"]:
            for path in repair["targets"]:
                self.assertTrue((BASE.parents[1] / path).is_file())

    def test_audit_rejects_wrong_order_subscription_and_crossed_streams(self):
        case = self.items["home", "empty-cwd"]
        result = subprocess.CompletedProcess([], 0, "[]", "")
        lines = [m.workspace.LIST, '{"sort":[{"key":"project_id","direction":"asc"}],"page":{"limit":200}}',
                 s.LIST, '{"workspaceId":"A2"}']
        self.assertEqual(s.observe(case, "node", result, lines, BASE), case["upstream"])
        for bad in ([], lines[2:], lines[2:] + lines[:2], lines + lines, lines[:-1],
                    [*lines[:3], '{"workspaceId":"A1"}'], [lines[0], '{"subscribe":{}}', *lines[2:]],
                    [lines[0], lines[1].replace("200", "200.0"), *lines[2:]]):
            with self.assertRaises(m.MatrixError):
                s.observe(case, "node", result, bad, BASE)
        for rc, out, err in ((0, "", "[]"), (0, "null", ""), (2, "", s.UNSUPPORTED), (0, "[]", "unexpected")):
            with self.assertRaises(m.MatrixError):
                s.observe(case, "rust", subprocess.CompletedProcess([], rc, out, err), lines, BASE)

    def test_replay_rejects_seed_and_projection_drift(self):
        for mutate in (lambda t: t["node"]["seed"].update(config="A2"),
                       lambda t: t["node"]["node_controls"].update(host=25),
                       lambda t: t["rust"]["source"].pop("source_revision"),
                       lambda t: t["rust"]["records"][0].update(exit=1),
                       lambda t: t["node"]["records"][0].update(code="WORKSPACE_SCRIPT_LIST_FAILED"),
                       lambda t: t["node"]["records"][7]["output"].reverse(),
                       lambda t: t["node"]["records"][7]["inbound"].reverse(),
                       lambda t: t["node"]["records"][7]["output"][0].pop("terminalId")):
            trace = deepcopy(self.traces)
            mutate(trace)
            with self.assertRaises(m.MatrixError):
                s.replay(trace)
