"""Terminal CLI evidence must distinguish an empty read from not issuing a lookup."""
from collections import Counter
from copy import deepcopy
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

from scripts.parity import terminal_cli as t

m = t.m
BASE = Path(t.__file__).parent


class TerminalCliTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.traces = {s: m._load_json(BASE / f"traces/{s}-cli-terminals.json") for s in t.SIDES}
        cls.report = t.replay(cls.traces)
        cls.items = {(r["target"], r["path"][1], r["variant"]): r for r in cls.report["items"]}

    def test_reviewed_commands_and_rust_build_are_required(self):
        self.assertEqual(t.vector_hash(), t.REVIEWED)
        self.assertEqual(len(self.items), 56)
        self.assertEqual(Counter((c["target"], tuple(c["path"])) for c in t.cases()), {
            (target, ("terminal", verb)): n for target in ("home", "host") for verb, n in (("ls", 16), ("capture", 12))})
        for case in t.cases():
            self.assertNotIn("--host", case["args"])
            self.assertNotIn("--home", case["args"])
            if case["path"][1] == "capture" and case["args"]:
                self.assertIn(case["args"][0], ("", "rp5l-terminal"))
        with self.assertRaisesRegex(m.MatrixError, "both captures"):
            t.replay({"node": self.traces["node"]})
        for args in ((Path("unused"), None), (None, Path("unused"))):
            with self.assertRaisesRegex(m.MatrixError, "both Rust build inputs"):
                t.capture(m.DEFAULT_UPSTREAM, *args)
        if os.getenv("PARITY_LIVE_NODE_CLI") == "1":
            self.assertEqual(t.capture(m.DEFAULT_UPSTREAM), {"node": self.traces["node"]})

    def test_real_worker_records_only_the_normalized_list_filter_and_no_capture(self):
        upstream = m.DEFAULT_UPSTREAM
        command = [shutil.which("node"), str(m._find_cli_bin(upstream))]
        with tempfile.TemporaryDirectory(prefix="rp5l-terminal-audit-") as tmp:
            root = Path(tmp)
            home = root / "node-home" / ".paseo"
            worker = [*m._node_command(upstream, root), "--publish-terminals"]
            journal = root / "terminal-methods"
            with m._isolated_daemon("Node", root, home, worker) as (endpoint, env, pid):
                ctx = (home, endpoint, {**env, "PASEO_DISABLE_UPDATE_CHECK": "1"}, pid)
                for target, verb, variant in (("home", "ls", "default"), ("host", "ls", "cwd-workspace"),
                                              ("home", "capture", "invalid-start"), ("host", "ls", "conflict-cwd")):
                    item = self.items[target, verb, variant]
                    case = next(c for c in t.cases() if c["id"] == item["id"])
                    before = journal.read_text()
                    result = t.cli.run_case(command, ctx, root / "project", case, case["args"])
                    raw = journal.read_text()
                    self.assertTrue(raw.startswith(before))
                    actual = t.observe(case, "node", result, raw[len(before):].splitlines())
                    self.assertEqual(actual, item["upstream"])
            self.assertEqual(journal.read_text().splitlines(), [t.ws.LIST, '{"cwd":"<project>"}',
                             t.ws.LIST, '{"workspaceId":"rp5l-workspace"}', t.ws.LIST, '{}'])

    def test_empty_directory_rejects_targets_before_any_terminal_action(self):
        plan = t.lookup_cases()
        self.assertEqual(len(plan), 32)
        self.assertFalse({c["id"] for c in plan}.intersection(c["id"] for c in t.cases()))
        if os.getenv("PARITY_LIVE_NODE_CLI") != "1":
            plan = [c for c in plan if (c["target"], c["path"][1], c["variant"]) in {
                ("home", "kill", "separator"), ("home", "kill", "missing-id"),
                ("host", "send-keys", "literal-first"), ("host", "send-keys", "literal-no-keys")}]
        upstream = m.DEFAULT_UPSTREAM.resolve()
        command = [shutil.which("node"), str(m._find_cli_bin(upstream))]
        with tempfile.TemporaryDirectory(prefix="rp5l-empty-terminal-") as tmp:
            rows, controls = t.cli.audited_batch(
                Path(tmp), upstream, command, "node", mode="--publish-terminals", journal_name="terminal-methods",
                plan=plan, control=t.control, observe=t.observe)
        self.assertEqual(controls, {"home": len(plan) // 2 + 1, "host": len(plan) // 2 + 1})
        self.assertEqual(Counter(row["outcome"] for row in rows), {
            "terminal_missing": 24 if len(plan) == 32 else 2, "argument_error": 8 if len(plan) == 32 else 2})
        for row in rows:
            if row["format"] == "commander":
                self.assertEqual(row["inbound"], [])
            else:
                self.assertEqual((row["code"], row["inbound"]), ("TERMINAL_NOT_FOUND", [{"type": t.ws.LIST}]))

    def test_filter_selection_and_option_conflicts_are_distinct(self):
        for target in t.TARGETS:
            for variant, fields in (
                ("default", {"cwd": "<project>"}), ("all", {}), ("cwd", {"cwd": "."}), ("blank", {"cwd": ""}),
                ("missing", {"cwd": "rp5l-absent"}), ("repeat-cwd", {"cwd": "rp5l-absent"}),
                ("empty-workspace", {"cwd": "<project>", "workspaceId": ""}),
                ("empty-workspace-cwd", {"cwd": ".", "workspaceId": ""}),
                *((key, {"workspaceId": "rp5l-workspace"}) for key in
                  ("workspace", "workspace-cwd", "cwd-workspace", "repeat-workspace")),
            ):
                node = self.items[target, "ls", variant]["upstream"]
                self.assertEqual(node["inbound"], [{"type": t.ws.LIST, **fields}])
                self.assertEqual((node["exit"], node["output"]), (0, []))
            for verb, variants in (("ls", ("conflict-cwd", "conflict-workspace", "missing-cwd", "missing-workspace")),
                                   ("capture", ("missing-id", "missing-start", "missing-end"))):
                for name in variants:
                    node = self.items[target, verb, name]["upstream"]
                    self.assertEqual((node["exit"], node["format"], node["inbound"]), (1, "commander", []))

    def test_lookup_precedes_line_validation_and_never_sends_capture(self):
        for target in t.TARGETS:
            for name in ("absent", "blank-id", "ansi", "range", "tail", "scrollback", "short", "invalid-start", "invalid-end"):
                node = self.items[target, "capture", name]["upstream"]
                self.assertEqual(node["inbound"], [{"type": t.ws.LIST}])
                self.assertEqual((node["exit"], node["code"], node["format"]), (1, "TERMINAL_NOT_FOUND", "json"))
                self.assertEqual(node["message"], "No terminal found matching: " + ("" if name == "blank-id" else t.TERM))
                self.assertIn("terminal ls --all", node["details"])

    def test_pair_and_repairs_do_not_confuse_unsupported_with_failed_validation(self):
        self.assertEqual(m._json_dump(self.report), (BASE / "cli-terminals-report.json").read_text())
        self.assertEqual(self.report["summary"], {
            "cases": 56, "repair_groups": 5, "results": {"unsupported": 56},
            "outcomes": {"node": {"empty_list": 24, "terminal_missing": 18, "argument_error": 14},
                         "rust": {"unsupported": 56}}, "list_queries": {"node": 42, "rust": 0},
            "node_list_controls": {s: {"home": 29, "host": 29} for s in ("node", "rust")}})
        for item in self.items.values():
            self.assertEqual(item["rust"], {"id": item["id"], "exit": 2, "code": None, "format": "clap",
                                            "outcome": "unsupported", "inbound": []})
        self.assertEqual({r["id"].split(":")[-1]: len(r["item_ids"]) for r in self.report["repairs"]},
                         {"ls-arguments": 8, "capture-arguments": 6, "capture-lookup": 18,
                          "ls-precedence": 14, "ls-scope": 10})
        for repair in self.report["repairs"]:
            for path in repair["targets"]:
                self.assertTrue((BASE.parents[1] / path).is_file())

    def test_capture_rejects_silent_logger_partial_filters_and_nonempty_controls(self):
        control = t.control("home")
        ok = subprocess.CompletedProcess([], 0, "[]", "")
        for lines in ([], [t.ws.LIST], ["{}", t.ws.LIST], [t.ws.LIST, '{"cwd":null}'],
                      [t.ws.CAPTURE, "{}"], [t.ws.LIST, "{}", t.ws.LIST, "{}"]):
            with self.assertRaises(m.MatrixError):
                t.observe(control, "node", ok, lines)
        for output, stderr in (("[{}]", ""), ("null", ""), ("[]", "unexpected")):
            with self.assertRaises(m.MatrixError):
                t.observe(control, "node", subprocess.CompletedProcess([], 0, output, stderr), [t.ws.LIST, "{}"])
        clap = subprocess.CompletedProcess([], 2, "", t.UNSUPPORTED)
        with self.assertRaises(m.MatrixError):
            t.observe(control, "node", clap, [])
        with self.assertRaises(m.MatrixError):
            t.observe(control, "rust", clap, [t.ws.LIST, "{}"])

    def test_replay_rejects_forged_methods_identity_controls_and_error_codes(self):
        for mutate in (lambda v: v["rust"]["source"].pop("source_revision"),
                       lambda v: v["node"]["node_list_controls"].update(home=28),
                       lambda v: v["rust"]["records"][0].update(inbound=[{"type": t.ws.LIST}]),
                       lambda v: v["node"]["records"][0].update(exit=False),
                       lambda v: v["node"]["records"][1].update(inbound=[{"type": t.ws.LIST, "cwd": ""}]),
                       lambda v: v["node"]["records"][16].update(code="INVALID_LINE_NUMBER"),
                       lambda v: v["node"]["records"][16]["inbound"].append({"type": t.ws.CAPTURE}),
                       lambda v: v["node"]["records"].reverse()):
            value = deepcopy(self.traces)
            mutate(value)
            with self.assertRaises(m.MatrixError):
                t.replay(value)
