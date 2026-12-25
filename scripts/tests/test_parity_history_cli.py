"""Regression checks for the paired, closed Agent CLI history fixture."""
import copy
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

BASE = Path(__file__).resolve().parents[1] / "parity"
sys.path.insert(0, str(BASE.parents[1]))
try:
    from scripts.parity import history_cli as h, matrix as m
finally:
    sys.path.pop(0)


class HistoryCliTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.packages = m._load_json(BASE / "contracts.json")["upstream"]["packages"]
        cls.traces = {s: m._load_json(BASE / f"traces/{s}-cli-history.json") for s in h.lists.SIDES}
        cls.report = h.compare(cls.traces, cls.packages)
        cls.by_id = {i["id"]: i for i in cls.report["items"]}

    def test_byte_replay_aliases_and_repairs(self):
        self.assertEqual(m._json_dump(self.report).encode(), (BASE / "cli-history-report.json").read_bytes())
        self.assertEqual(self.report["summary"], {"cases": 62, "alias_differences": 0, "repair_groups": 4,
                         "results": {"match": 52, "parse_changed": 6, "diagnostic_changed": 4}})
        self.assertEqual(len(self.report["alias_edges"]), 31)
        self.assertCountEqual([i["id"] for i in self.by_id.values() if i["category"] != "match"],
                              [k for r in self.report["repairs"] for k in r["item_ids"]])
        self.assertFalse(any("--follow" in i["args"] for i in self.by_id.values()))
        self.assertNotRegex(m._json_dump(self.report), r"/home/|rp5l-history-|127\.0\.0\.1:")

    def test_projected_time_boundary_and_filter_precede_tail(self):
        def logs(variant):
            return self.by_id["cli-case:logs:" + variant]["upstream"]["events"]
        self.assertEqual(logs("full"), ["u1", "a1", "t1", "a2", "u2", "a3"])
        self.assertEqual(h.EVENTS["a1"]["text"], "part two")
        self.assertEqual(h.EVENTS["t1"]["status"], "completed")
        self.assertEqual(logs("since-3"), logs("full")[1:])
        self.assertEqual(logs("since-5"), logs("full")[2:])
        self.assertEqual(logs("since-6"), ["t1", "u2", "a3"])
        self.assertEqual(logs("since-7"), logs("tail-2"))
        self.assertEqual(logs("tail-tools"), ["t1"])
        for variant in ("since-9", "tail-0", "filter-errors", "filter-permissions", "filter-bogus"):
            self.assertEqual(logs(variant), [])

    def test_errors_distinguish_same_code_and_plain_stderr(self):
        for variant, codes, exits in (("absent", [None, "AGENT_NOT_FOUND"], [1, 1]),
                                      ("bad-since", ["INVALID_TIMESTAMP"] * 2, [1, 1]),
                                      ("bad-tail", [None, None], [1, 2])):
            case = self.by_id["cli-case:logs:" + variant]
            self.assertEqual([case[s]["code"] for s in ("upstream", "rust")], codes)
            self.assertEqual([case[s]["exit"] for s in ("upstream", "rust")], exits)
            with self.assertRaises(m.MatrixError):
                h.observe(case, subprocess.CompletedProcess([], 1, "", "transport failure"), Path("."))

    def test_missing_descriptor_field_and_event_swap_are_not_matches(self):
        traces = copy.deepcopy(self.traces)
        rows = {r["id"]: r for r in traces["rust"]["records"]}
        rows["cli-case:inspect:full"]["descriptor"].pop("ArchivedAt")
        rows["cli-case:logs:tail-2"]["events"].reverse()
        result = h.compare(traces, self.packages)
        self.assertEqual(result["summary"]["alias_differences"], 2)
        self.assertEqual(result["summary"]["results"]["fields_changed"], 1)
        self.assertEqual(result["summary"]["results"]["events_changed"], 1)

    def test_unreviewed_data_missing_shards_and_mixed_evidence_fail(self):
        for mutate in (lambda t: t["records"].pop(), lambda t: t["records"].reverse(),
                       lambda t: t["source"].update(side="rust"),
                       lambda t: t["records"][0]["descriptor"].update(extra="unknown"),
                       lambda t: t["records"][12]["events"].reverse(),
                       lambda t: t["records"][0]["descriptor"].update(Id="B")):
            traces = copy.deepcopy(self.traces)
            mutate(traces["node"])
            with self.assertRaises(m.MatrixError):
                h.compare(traces, self.packages)
        with tempfile.TemporaryDirectory() as tmp:
            (Path(tmp) / "node-cli-history.json").symlink_to(BASE / "traces/node-cli-history.json")
            with self.assertRaisesRegex(m.MatrixError, "rust-cli-history.json"):
                h.report(Path(tmp))
