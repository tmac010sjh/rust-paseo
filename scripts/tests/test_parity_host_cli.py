"""Keep Host lookup diagnostics separate from actual host mutations and direct RPC samples."""
from collections import Counter
import os
from pathlib import Path
import subprocess
import unittest

from scripts.parity import host_cli as h, matrix as m

BASE = Path(m.__file__).parent


class HostCliBoundaryTests(unittest.TestCase):
    def test_reviewed_corpus_never_supplies_a_destination(self):
        self.assertEqual(h.vector_hash(), h.REVIEWED)
        plan = list(h.cases())
        self.assertEqual(len({c["id"] for c in plan}), 40)
        for target in ("home", "host"):
            rows = [c for c in plan if c["target"] == target]
            self.assertEqual(len(rows), 20)
            self.assertEqual({c["path"][1] for c in rows}, {"inspect", "update", "enable", "disable", "rm", "add"})
            for c in rows:
                self.assertEqual(c["path"][0], "host")
                self.assertNotIn("--connection", c["args"])
                if c["path"][1] == "add":
                    self.assertIn(c["args"], ([], ["--meta"], ["--meta", "bad"]))
                elif c["args"] and c["variant"] != "missing-bad-meta":
                    self.assertEqual(c["args"][0], "rp5l-absent")
                if c["path"][1] not in ("update", "add"):
                    self.assertIn(c["args"], ([], ["rp5l-absent"]))

    def test_pinned_node_replay_alone_is_not_a_cli_pair(self):
        trace = m._load_json(BASE / "traces/node-cli-hosts.json")
        packages = m._load_json(BASE / "contracts.json")["upstream"]["packages"]
        h.check_trace(trace, "node", packages)
        self.assertEqual(trace["empty_list_controls"], {"home": 21, "host": 21})
        self.assertEqual(Counter((r["outcome"], tuple(r["methods"])) for r in trace["records"]), {
            ("missing_registration_id", ()): 12, ("missing_connection", ()): 4,
            ("missing_meta_value", ()): 4, ("unknown_registration", (h.LIST,)): 20})
        with self.assertRaisesRegex(m.MatrixError, "both captures"):
            h.replay({"node": trace})
        for args in ((Path("unused"), None), (None, Path("unused"))):
            with self.assertRaisesRegex(m.MatrixError, "both Rust build inputs"):
                h.capture(m.DEFAULT_UPSTREAM, *args)
        if os.getenv("PARITY_LIVE_NODE_CLI") == "1":
            self.assertEqual(h.capture(m.DEFAULT_UPSTREAM), {"node": trace})

    def test_paired_replay_preserves_rejection_order_and_same_code_message_drift(self):
        report = h.report(BASE / "traces")
        self.assertEqual(m._json_dump(report), (BASE / "cli-hosts-report.json").read_text())
        self.assertEqual(report["summary"], {
            "cases": 40, "lookup_changes": 8, "lookups": {"upstream": 20, "rust": 12},
            "repair_groups": 5, "results": {"diagnostic_only": 28, "outcome_changed": 12}})
        self.assertEqual({r["id"].split(":")[-1]: len(r["item_ids"]) for r in report["repairs"]}, {
            "argument": 12, "meta-before-argument": 4, "lookup": 8, "message": 12, "meta-value": 4})
        for item in report["items"]:
            group = item["repair_id"].split(":")[-1]
            node, rust = item["upstream"], item["rust"]
            self.assertEqual(item["category"] == "outcome_changed", group in ("lookup", "meta-before-argument"))
            if group == "lookup":
                self.assertEqual(item["path"], ["host", "update"])
                self.assertEqual((node["methods"], node["code"]), ([h.LIST], "host_unknown"))
                self.assertEqual((rust["methods"], rust["outcome"]), ([], "invalid_meta_syntax"))
            elif group == "message":
                self.assertEqual(item["changes"], ["message"])
                self.assertEqual((node["message"], rust["message"]), (
                    "Unknown registration rp5l-absent", "Unknown host registration"))
            else:
                self.assertEqual((node["methods"], rust["methods"]), ([], []))
                self.assertEqual((node["exit"], rust["exit"]), (1, 2))
                if group == "meta-before-argument":
                    self.assertIn(node["outcome"], ("missing_connection", "missing_registration_id"))
                    self.assertEqual(rust["outcome"], "invalid_meta_syntax")

    def test_replay_rejects_misplaced_lookups_missing_controls_and_crossed_rows(self):
        node = m._load_json(BASE / "traces/node-cli-hosts.json")
        for mutate in (lambda t: t["records"][1].update(methods=[]),
                       lambda t: t["records"][-1].update(methods=[h.LIST]),
                       lambda t: t["empty_list_controls"].update(home=20),
                       lambda t: t["records"].reverse(), lambda t: t["records"].pop(),
                       lambda t: t["source"].update(vector_sha256="0" * 64)):
            rust = m._load_json(BASE / "traces/rust-cli-hosts.json")
            mutate(rust)
            with self.assertRaises(m.MatrixError):
                h.replay({"node": node, "rust": rust})

    def test_list_boundary_rejects_contamination_and_silent_loggers(self):
        for stdout, methods in (("[{}]", [h.LIST]), ("{}", [h.LIST]), ("null", [h.LIST]), ("[]", []),
                                ("[]", [h.LIST] * 2), ("[]", ["unexpected"]), ("[]", ["hosts.update.request"])):
            with self.subTest(output=stdout, methods=methods), self.assertRaises(m.MatrixError):
                h.check_empty(subprocess.CompletedProcess([], 0, stdout, ""), methods)
        for rc, stderr in ((1, ""), (0, "warning")):
            with self.assertRaises(m.MatrixError):
                h.check_empty(subprocess.CompletedProcess([], rc, "[]", stderr), [h.LIST])

    def test_wrong_id_extra_error_fields_and_unexpected_methods_fail_closed(self):
        case = next(c for c in h.cases() if c["id"] == "cli-case:host.inspect:home-absent")
        error = {"message": "Unknown registration rp5l-absent", "code": "host_unknown"}
        for change, methods in (({"message": "Unknown registration other"}, [h.LIST]),
                                ({"code": "invalid_metadata"}, [h.LIST]), ({"details": "extra"}, [h.LIST]),
                                ({}, []), ({}, [h.LIST, "hosts.remove.request"]), ({}, [h.LIST, h.LIST])):
            result = subprocess.CompletedProcess([], 1, "", m._json_dump({"error": {**error, **change}}))
            with self.subTest(change=change, methods=methods), self.assertRaises(m.MatrixError):
                h.observe(case, "node", result, methods)
        for stdout, stderr in (("{}", ""), ("", "not json"), ("", "error: missing required argument 'id'\n")):
            with self.assertRaises(m.MatrixError):
                h.observe(case, "node", subprocess.CompletedProcess([], 1, stdout, stderr), [h.LIST])
