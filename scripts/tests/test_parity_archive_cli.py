"""Bounded archive audit: distinguish lookups, archive calls, CLI output and state."""
import copy
import json
from pathlib import Path
import subprocess
import sys
import unittest

BASE = Path(__file__).resolve().parents[1] / "parity"
sys.path.insert(0, str(BASE.parents[1]))
try:
    from scripts.parity import archive_cli as a, matrix as m
finally:
    sys.path.pop(0)


class ArchiveCliTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.traces = {s: m._load_json(BASE / f"traces/{s}-cli-archive.json") for s in a.lists.SIDES}
        cls.packages = m._load_json(BASE / "contracts.json")["upstream"]["packages"]
        cls.cli = a.cli.report(BASE / "traces")
        cls.report = a.compare(cls.traces, cls.packages, cls.cli)

    def test_byte_replay_and_complete_cross_product(self):
        self.assertEqual(m._json_dump(self.report), (BASE / "cli-archive-report.json").read_text())
        self.assertEqual(self.report["summary"], {"cases": 40, "rechecks": 12, "repair_groups": 1,
            "results": {"match": 16, "outcome_changed": 24}, "lookup_changes_including_rechecks": 28,
            "archive_call_changes": 24, "readback_changes": 0})
        self.assertEqual(len({i["id"] for i in self.report["items"]}), 40)
        for batch in a.batches():
            self.assertEqual([c["phase"] for c in batch], ["first", "repeat", "first", "repeat", "seed"])
            for c in batch:
                self.assertEqual(c["args"][1:], ["--force"] if c["force"] else [])
                self.assertEqual(c["args"][0], a.IDS[c["agent"]][:7 if c["selector"] == "prefix" else None])
        self.assertNotRegex(m._json_dump(self.report), r"/home/|rp5l-archive-|127\.0\.0\.1:|\d\d:\d\d:\d\d\.|[0-9a-f]{8}-0000-4000")

    def test_same_missing_diagnostic_is_not_an_archive_request(self):
        witnesses = self.report["rechecks"]
        self.assertCountEqual([w["sample_id"] for w in witnesses], ["cli-case:" + c["id"] for c in a.rechecks()])
        for w in witnesses:
            if ":no-id" in w["sample_id"]:
                self.assertEqual((w["upstream"], w["rust"]), ([], []))
                self.assertNotIn("direct_rpc_id", w)
                continue
            uuid = ":uuid" in w["sample_id"]
            self.assertEqual(w["upstream"], [a.GET] if uuid else [a.LIST, a.GET])
            self.assertEqual(w["rust"], [a.GET, a.LIST])
            self.assertEqual(w["direct_rpc_id"], "rpc:agent-missing:archive" + ("-uuid" if uuid else ""))
        original = copy.deepcopy(self.cli)
        next(i for i in original["items"] if i["id"] == witnesses[-1]["sample_id"])["rust"]["code"] = None
        with self.assertRaisesRegex(m.MatrixError, "original CLI"):
            a.compare(self.traces, self.packages, original)

    def test_extra_archive_calls_are_not_timestamp_overwrites(self):
        changed = []
        for item in self.report["items"]:
            node, rust = item["upstream"], item["rust"]
            self.assertEqual(node["after"], rust["after"])
            self.assertEqual(node["reported"], rust["reported"])
            self.assertEqual(rust["methods"], [a.GET, a.ARCHIVE])
            self.assertEqual((rust["exit"], rust["code"]), (0, None))
            self.assertEqual(item["id"] in self.report["lookup_changes"], item["selector"] == "prefix")
            if item["phase"] == "first":
                self.assertEqual(item["category"], "match")
                self.assertEqual(node["methods"][-1], a.ARCHIVE)
                self.assertEqual((node["before"], node["after"]), (None, "first"))
            else:
                changed.append(item["id"])
                self.assertNotIn(a.ARCHIVE, node["methods"])
                self.assertEqual((node["exit"], node["code"]), (1, "AGENT_ALREADY_ARCHIVED"))
                self.assertEqual(node["before"], node["after"])
                self.assertEqual(item["category"], "outcome_changed")
        self.assertEqual(changed, self.report["archive_call_changes"])
        self.assertEqual(changed, self.report["repairs"][0]["item_ids"])

    def test_wrong_target_timestamp_and_neighbor_changes_fail_closed(self):
        case = next(a.cases())
        stamp = "2026-02-01T00:00:00.001Z"
        after = {**a.INITIAL, "F": stamp}
        body = {"agentId": a.IDS["F"], "status": "archived", "archivedAt": stamp}
        for change, state in (({"agentId": a.IDS["B"]}, after), ({"archivedAt": a.INITIAL["R"]}, after),
                              ({}, {**after, "B": stamp}), ({}, a.INITIAL)):
            with self.assertRaises(m.MatrixError):
                a.observe(case, subprocess.CompletedProcess([], 0, json.dumps({**body, **change}), ""), a.INITIAL, state)
        replay = copy.deepcopy(self.traces)
        replay["rust"]["records"][1].update(after="replaced", reported="replaced")
        self.assertEqual(a.compare(replay, self.packages, self.cli)["summary"]["readback_changes"], 1)

    def test_mixed_or_incomplete_windows_cannot_be_replayed(self):
        for mutate in (lambda t: t["source"].update(vector_sha256="0" * 64), lambda t: t["records"].pop(),
                       lambda t: t["records"].reverse(), lambda t: t["rechecks"].pop(),
                       lambda t: t["rechecks"][0].update(methods=[a.LIST]),
                       lambda t: t["rechecks"][2]["methods"].append(a.ARCHIVE),
                       lambda t: t["records"][0].update(methods=[a.ARCHIVE]),
                       lambda t: t["records"][1].update(before="seed"),
                       lambda t: t["records"][1].update(reported="unreviewed"),
                       lambda t: t["records"][1]["methods"].append("unexpected")):
            traces = copy.deepcopy(self.traces)
            mutate(traces["rust"])
            with self.assertRaises(m.MatrixError):
                a.compare(traces, self.packages, self.cli)
