"""Counterexamples for the fixed Star-2/W list graph."""
import copy
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

BASE = Path(__file__).resolve().parents[1] / "parity"
sys.path.insert(0, str(BASE.parents[1]))
try:
    from scripts.parity import coverage_report as coverage, list_behavior as lists, matrix as m
finally:
    sys.path.pop(0)


class DesignTests(unittest.TestCase):
    def test_star_and_exact_one_bit_edges(self):
        plan = list(lists.cases())
        self.assertEqual(len({case["id"] for case in plan}), 40)
        self.assertEqual([len(lists.cells(c)) for c in lists.PLAN.values()], [40, 40, 24, 24])
        self.assertEqual([len(list(lists.edges(c))) for c in lists.PLAN.values()], [11, 11, 6, 6])
        for case in plan:
            self.assertEqual(case["args"][-1 if case["variant"][3] == "1" else 0], "--json")
        partial = lists.cells([c for c in lists.AGENT if c[3] == "0"])
        self.assertNotIn("DE:11", partial)
        self.assertIn("CE:11", partial)

    def test_age_is_volatile_but_not_presence(self):
        raw = {"id": next(iter(lists.IDS)), "created": "2 minutes ago"}
        def project(obj):
            return lists.project("ls", [obj], Path("/example"), None)
        self.assertEqual(project(raw), project(dict(raw, created="3 minutes ago")))
        self.assertNotEqual(project(raw), project(dict(raw, created=None)))
        with self.assertRaises(m.MatrixError):
            project(dict(raw, secret="unknown"))

    def test_fixture_scope_before_aliasing(self):
        def workspace(rows):
            return lists.project("workspace.ls", rows, Path("/example"), "w")
        self.assertEqual(workspace([]), [])
        self.assertEqual(workspace([{"workspaceId": "w"}]), [{"workspaceId": "W"}])
        for rows in ({}, [[]], [{}], [{"workspaceId": "w", "id": "foreign"}],
                     [{"workspaceId": "w", "labels": {"fixture": "F"}}], [{"workspaceId": "other"}]):
            with self.subTest(rows=rows), self.assertRaises(m.MatrixError):
                workspace(rows)
        for value in ([], {"nested": "F"}, "foreign"):
            with self.assertRaises(m.MatrixError):
                lists.project("ls", [{"id": value}], Path("/example"), None)

    def test_age_is_volatile_but_not_presence(self):
        raw = {"id": next(iter(lists.IDS)), "created": "2 minutes ago"}
        def project(obj):
            return lists.project("ls", [obj], Path("/example"), None)
        self.assertEqual(project(raw), project(dict(raw, created="3 minutes ago")))
        self.assertNotEqual(project(raw), project(dict(raw, created=None)))
        with self.assertRaises(m.MatrixError):
            project(dict(raw, secret="unknown"))


class ListTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.packages = m._load_json(BASE / "contracts.json")["upstream"]["packages"]
        cls.traces = {s: m._load_json(BASE / f"traces/{s}-cli-lists.json") for s in lists.SIDES}
        cls.report = lists.compare(cls.traces, cls.packages)

    def test_byte_replay_and_repair_links(self):
        self.assertEqual(m._json_dump(self.report).encode(), (BASE / "cli-lists-report.json").read_bytes())
        summary = self.report["summary"]
        self.assertEqual((summary["primary_calls"], summary["match"], summary["repair_groups"]), (80, 17, 3))
        for side in lists.SIDES:
            self.assertEqual(len(self.traces[side]["rechecks"]), 6)
            self.assertEqual((summary[side]["lists"], summary[side]["comparable_edges"]), (40, 34))
            self.assertFalse(any(lists.changed(edge[side]) for edge in self.report["alias_edges"]))
        self.assertCountEqual([i["id"] for i in self.report["items"] if i["category"] != "match"],
                              [k for r in self.report["repairs"] for k in r["item_ids"]])
        for p in ("ls", "agent.ls"):
            edges = self.report["paths"][p]["edges"]
            self.assertEqual([e["node"]["added"] for e in edges if e["axis"] == "E"], [["B"], ["B"]])
            self.assertEqual([e["rust"]["added"] for e in edges if e["axis"] == "E"], [[], []])
            for side in lists.SIDES:
                self.assertEqual(edges[-1][side]["added"], ["R"])

    def test_reject_empty_and_host_only_swallow(self):
        for variant in ("00000", "10001"):
            trace = copy.deepcopy(self.traces["node"])
            for row in trace["records"] + trace["rechecks"]:
                if row["id"].endswith("list-" + variant):
                    row["members"].pop(0)
            with self.assertRaisesRegex(m.MatrixError, "membership"):
                lists.check_trace(trace, "node", self.packages)

    def test_detect_equal_count_swap_flag_order_and_absence(self):
        row = self.traces["node"]["records"][11]
        def change(mutate):
            altered = copy.deepcopy(row)
            mutate(altered["members"])
            return lists.delta("ls", row, altered)
        self.assertEqual(change(lambda a: a[1].update(id="F"))["removed"], ["B"])
        self.assertEqual(change(lambda a: a[1].update(background=False))["fields"], {"B": ["background"]})
        self.assertTrue(change(lambda a: a.reverse())["reordered"])
        self.assertEqual(change(lambda a: a[1].pop("archivedAt"))["fields"], {"B": ["archivedAt"]})

    def test_field_deltas_include_membership_failures(self):
        groups = {g["member"]: g for g in self.report["field_deltas"]}
        self.assertEqual({k: len(v["sample_ids"]) for k, v in groups.items()}, {"F": 18, "R": 2, "W": 5})
        self.assertEqual(groups["F"]["fields"]["archivedAt"], "null->absent")
        self.assertEqual(groups["R"]["fields"]["archivedAt"], "string->absent")
        self.assertTrue(set(groups["R"]["sample_ids"]) <= set(groups["F"]["sample_ids"]))
        row = self.traces["node"]["records"][0]
        altered = copy.deepcopy(row)
        altered["members"][0].update(background=0, labels={})
        item = dict(path="ls", id=row["id"], changes=lists.delta("ls", row, altered), upstream=row, rust=altered)
        self.assertEqual(lists.field_deltas([item])[0]["fields"],
                         {"background": "boolean->number", "labels": "object:value"})

    def test_seed_binding_and_reverse_ids(self):
        self.assertEqual(self.report["reverse_ids"], [case["id"] for case in reversed(list(lists.cases()))
                                                     if lists.repeat(case)])
        for field, wrong in (("shortId", "2000000"), ("name", "B"), ("labels", {"fixture": "B"}),
                             ("createdAt", lists.AGENTS["B"]["createdAt"])):
            trace = copy.deepcopy(self.traces["node"])
            row = next(r for r in trace["records"] if r["id"] == "cli-case:ls:list-01000")
            row["members"][0][field] = wrong
            with self.subTest(field=field), self.assertRaisesRegex(m.MatrixError, "unbound"):
                lists.check_trace(trace, "node", self.packages)

    def test_control_drift_invalidates_shard(self):
        trace = copy.deepcopy(self.traces["rust"])
        trace["rechecks"].pop()
        with self.assertRaisesRegex(m.MatrixError, "drift"):
            lists.check_trace(trace, "rust", self.packages)

    def test_old_report_independent_but_full_index_requires_all_three_files(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(coverage, "BASE", Path(tmp)):
            root = Path(tmp)
            (root / "traces").mkdir()
            for src in [*BASE.glob("*.json"), *(BASE / "traces").glob("*.json")]:
                (root / src.relative_to(BASE)).symlink_to(src)
            for name in ("traces/node-cli-lists.json", "traces/rust-cli-lists.json", "cli-lists-report.json"):
                (root / name).unlink()
                self.assertEqual(lists.cli.report(root / "traces"), m._load_json(BASE / "cli-report.json"))
                with self.assertRaisesRegex(m.MatrixError, name):
                    coverage.build()
                (root / name).symlink_to(BASE / name)
            report = root / "cli-lists-report.json"
            report.unlink()
            report.write_bytes((BASE / report.name).read_bytes().replace(b"\n", b"\r\n"))
            with self.assertRaisesRegex(m.MatrixError, "cli-lists-report.json is stale"):
                coverage.build()
