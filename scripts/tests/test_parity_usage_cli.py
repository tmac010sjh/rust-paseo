"""No-source usage: CLI grammar, handler order, stream completion and replay safety."""
from collections import Counter
from copy import deepcopy
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

from scripts.parity import coverage_report as coverage, usage_cli as u

m = u.m
BASE = Path(m.__file__).parent


class UsageOracleTests(unittest.TestCase):
    """Use the fixed plan, not arguments loaded from a saved trace."""

    def test_live_isolated_worker_checks_each_kind_of_result_and_each_control(self):
        upstream = m.DEFAULT_UPSTREAM.resolve()
        command = [shutil.which("node"), str(m._find_cli_bin(upstream))]
        cases = {(c["target"], ".".join(c["path"]), c["variant"]): c for c in u.cases()}
        samples = [cases[key] for key in (
            ("home", "usage", "default"), ("home", "usage.ls", "override-blank"),
            ("host", "usage.inspect", "report"), ("host", "usage.inspect", "blank-parent"),
            ("host", "usage.inspect", "parent-missing-report"))]
        with tempfile.TemporaryDirectory(prefix="rp5l-usage-audit-") as tmp:
            root = Path(tmp)
            rows, controls = u.cli.audited_batch(
                root, upstream, command, "node", mode="--publish-usage", journal_name="usage-methods",
                plan=samples, control=lambda target: cases[target, "usage", "default"], observe=u.observe)
            self.assertEqual(rows, [u.expected(s) for s in samples])
            self.assertEqual(controls, {"home": 3, "host": 4})
            journal = (root / "usage-methods").read_text().splitlines()
            self.assertEqual(journal[::3], [u.ws.LIST] * 11)
            self.assertEqual([json.loads(line) for line in journal[1::3]], [
                {}, {}, {}, {"agentId": ""}, {}, {}, {}, {"reportIds": ["rp5l-report"]}, {}, {}, {}])
            self.assertEqual([json.loads(line) for line in journal[2::3]], [
                {"type": u.ws.REPLY, "error": "Unknown agent: " if i == 3 else None} for i in range(11)])


class UsageCliTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.node = m._load_json(BASE / "traces/node-cli-usage.json")
        cls.report = coverage.usage_oracle()
        cls.items = {(r["target"], r["cli_item_id"], r["variant"]): r for r in cls.report["items"]}

    def test_reviewed_arguments_only_and_pinned_dual_builds(self):
        self.assertEqual(u.vector_hash(), u.REVIEWED)
        self.assertEqual(Counter(c["target"] for c in u.cases()), {"home": 31, "host": 31})
        for case in u.cases():
            self.assertEqual(case["argv"][0], "usage")
            self.assertFalse(any(arg.startswith("--refresh") for arg in case["argv"]))
            self.assertEqual(case["path"], [s for s in case["argv"] if s in ("usage", "ls", "inspect")])
        for args in ((Path("unused"), None), (None, Path("unused"))):
            with self.assertRaisesRegex(m.MatrixError, "both Rust build inputs"):
                u.capture(m.DEFAULT_UPSTREAM, *args)
        with self.assertRaisesRegex(m.MatrixError, "both captures"):
            u.replay({"node": self.node})
        if os.getenv("PARITY_LIVE_NODE_CLI") == "1":
            self.assertEqual(u.capture(m.DEFAULT_UPSTREAM), {"node": self.node})

    def test_default_action_is_separate_and_last_agent_even_blank_wins(self):
        for target in u.TARGETS:
            for path in ("cli:usage", "cli:usage.ls"):
                for name in ("default", "extra"):
                    row = self.items[target, path, name]["upstream"]
                    self.assertEqual((row["exit"], row["output"], row["inbound"]), (0, [], [{"type": u.ws.LIST}]))
            for path, name, value in (("usage", "last-blank", ""), ("usage", "repeat", "rp5l-other"),
                                      ("usage.ls", "parent", "rp5l-absent"), ("usage.ls", "blank-parent", ""),
                                      ("usage.ls", "override", "rp5l-other"), ("usage.ls", "override-blank", ""),
                                      ("usage.ls", "equals", "rp5l-absent")):
                item = self.items[target, "cli:" + path, name]
                row = item["upstream"]
                self.assertEqual(row["inbound"], [{"type": u.ws.LIST, "agentId": value}])
                self.assertEqual(row["completions"], [{"type": u.ws.REPLY, "error": "Unknown agent: " + value}])
                self.assertEqual((row["exit"], row["code"], row["message"], row["details"]),
                                 (1, "UNKNOWN_ERROR", "Unknown agent: " + value, "<error-stack>"))
            self.assertEqual(self.items[target, "cli:usage.ls", "override-blank"]["argv"],
                             ["usage", "--agent", "rp5l-absent", "ls", "--agent", ""])

    def test_inspect_requires_two_successful_reads_but_conflicts_and_parse_errors_require_none(self):
        for item in self.report["items"]:
            row = item["upstream"]
            if row["outcome"] == "argument_error":
                self.assertEqual((row["exit"], row["format"], row["inbound"], row["code"]), (1, "commander", [], None))
            elif row["outcome"] == "conflict":
                self.assertEqual((row["exit"], row["format"], row["inbound"], row["code"]), (1, "json", [], "INVALID_OPTIONS"))
                self.assertIn("usage ls --agent", row["message"])
            elif item["path"] == ["usage", "inspect"]:
                report = {"blank": "", "separator": "rp5l-other", "other": "rp5l-other"}.get(item["variant"], "rp5l-report")
                self.assertEqual(row["inbound"], [{"type": u.ws.LIST}, {"type": u.ws.LIST, "reportIds": [report]}])
                self.assertEqual(row["completions"], [{"type": u.ws.REPLY, "error": None}] * 2)
                self.assertEqual((row["exit"], row["code"], row["message"]),
                                 (1, "REPORT_NOT_FOUND", "Unknown usage report: " + report))
        row = self.items["home", "cli:usage.inspect", "parent-missing-report"]["upstream"]
        self.assertEqual(row["message"], "missing required argument 'report-id'")

    def test_audit_rejects_wrong_query_order_extra_reads_stacks_and_crossed_streams(self):
        case = self.items["home", "cli:usage.inspect", "report"]
        err = {k: case["upstream"][k] for k in ("message", "code")}
        result = subprocess.CompletedProcess([], 1, "", json.dumps({"error": err}))
        ok = json.dumps({"type": u.ws.REPLY, "error": None})
        lines = [u.ws.LIST, "{}", ok, u.ws.LIST, '{"reportIds":["rp5l-report"]}', ok]
        self.assertEqual(u.observe(case, "node", result, lines), case["upstream"])
        for bad in (lines[3:] + lines[:3], lines[:3], lines + lines[:3], [u.ws.LEGACY, *lines[1:]],
                    [u.ws.LIST, '{"forceRefresh":false}', *lines[2:]], [*lines[:4], '{"reportIds":[]}', ok],
                    lines[:-1], lines + [ok], [*lines[:2], *lines[3:], ok], [*lines[:2], 'unexpected', *lines[3:]]):
            with self.assertRaises(m.MatrixError):
                u.observe(case, "node", result, bad)
        for reply in ({"type": u.ws.REPLY}, {"type": u.ws.REPLY, "error": None, "reports": []},
                      {"type": "usage.list_reports.update", "error": None},
                      {"type": u.ws.REPLY, "error": "Unknown agent: "}):
            with self.assertRaises(m.MatrixError):
                u.observe(case, "node", result, [*lines[:-1], json.dumps(reply)])
        result.stdout, result.stderr = result.stderr, ""
        with self.assertRaises(m.MatrixError):
            u.observe(case, "node", result, lines)
        agent = self.items["home", "cli:usage", "blank"]
        result.stdout = ""
        for details in (None, "<error-stack>", "Error: unrelated\n    at example"):
            result.stderr = json.dumps({"error": {"code": "UNKNOWN_ERROR", "message": "Unknown agent: ", "details": details}})
            with self.assertRaises(m.MatrixError):
                u.observe(agent, "node", result, [u.ws.LIST, '{"agentId":""}',
                         json.dumps({"type": u.ws.REPLY, "error": "Unknown agent: "})])

    def test_controls_are_not_primary_and_replies_have_no_stack_or_request_id(self):
        self.assertNotRegex(m._json_dump(self.node), r"file://|/home/|127\.0\.0\.1:\d+|requestId|    at ")
        self.assertEqual(self.node["node_controls"], {"home": 32, "host": 32})
        self.assertEqual(Counter(r["outcome"] for r in self.node["records"]), {
            "empty_list": 8, "agent_missing": 26, "report_missing": 10, "argument_error": 10, "conflict": 8})
        replies = [q for r in self.node["records"] for q in r["completions"]]
        self.assertEqual(Counter(r["error"] is None for r in replies), {True: 28, False: 26})

    def test_coverage_rejects_argv_selector_gate_order_and_completion_drift(self):
        rpcs = m._load_json(BASE / "rpc-report.json")
        for mutate in (lambda cli, rpc, suite: suite["usage_features"]["upstream"].update(usageSources=False),
                       lambda cli, rpc, suite: suite.update(upstream="another-server"),
                       lambda cli, rpc, suite: cli["override"].update(cli_item_id="cli:usage"),
                       lambda cli, rpc, suite: cli["override"]["argv"].reverse(),
                       lambda cli, rpc, suite: cli["report"]["upstream"]["inbound"].reverse(),
                       lambda cli, rpc, suite: cli["report"]["upstream"]["completions"][0].update(error="missing"),
                       lambda cli, rpc, suite: cli["report"]["upstream"].update(code="UNKNOWN_ERROR"),
                       lambda cli, rpc, suite: rpc["report"]["request_fields"].update(forceRefresh=False),
                       lambda cli, rpc, suite: rpc["agent-blank"]["upstream"]["error_fields"].update(error=None),
                       lambda cli, rpc, suite: rpc["default"]["upstream"].update(updates_before_completion=False),
                       lambda cli, rpc, suite: rpc["report-blank"]["upstream"].update(reports_field_present=True),
                       lambda cli, rpc, suite: rpc["report-other"]["upstream"].update(response_type=u.ws.LEGACY_REPLY)):
            commands = deepcopy(self.report)
            direct = {"suites": deepcopy([s for s in rpcs["suites"] if s["name"] == "usage"]),
                      "items": deepcopy([r for r in rpcs["items"] if r["suite"] == "usage"])}
            mutate({i["variant"]: i for i in commands["items"]}, {r["request_id"]: r for r in direct["items"]},
                   direct["suites"][0])
            rows = {i["cli_item_id"]: {} for i in commands["items"]}
            with self.assertRaisesRegex(m.MatrixError, "usage"):
                coverage._usage_references(rows, commands, direct)

    def test_replay_rejects_vector_control_and_projection_drift(self):
        packages = m._load_json(BASE / "contracts.json")["upstream"]["packages"]
        for mutate in (lambda t: t["source"].update(vector_sha256=u.ws.VECTOR),
                       lambda t: t["node_controls"].update(host=31),
                       lambda t: t["records"][0].update(output=[{}]),
                       lambda t: t["records"][2].update(details="raw"),
                       lambda t: t["records"][3]["inbound"][0].pop("agentId"),
                       lambda t: t["records"][19]["completions"].pop(),
                       lambda t: t["records"][2]["completions"][0].update(error=None),
                       lambda t: t["records"][19]["inbound"].reverse()):
            trace = deepcopy(self.node)
            mutate(trace)
            with self.assertRaises(m.MatrixError):
                u.check_trace(trace, "node", packages)
