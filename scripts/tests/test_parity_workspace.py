#!/usr/bin/env python3
"""Workspace evidence, cursor lineage and counterfactual relation tests."""

from collections import Counter
from copy import deepcopy
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest

BASE = Path(__file__).resolve().parents[1] / "parity"
sys.path.insert(0, str(BASE.parents[1]))
try:
    from scripts.parity import matrix, workspace_relations as ws
finally:
    sys.path.pop(0)


def replies(trace):
    messages = [record["message"]["message"] for record in trace["records"][3::2]]
    return {msg["payload"]["requestId"]: msg for msg in messages}


def fail(message):
    key = message["payload"]["requestId"]
    message.update(type="rpc_error", payload={"requestId": key, "requestType": ws.METHODS[key],
                                             "code": "UNSUPPORTED_REQUEST", "error": "Request is not integrated yet"})


class WorkspaceRelationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.vector = matrix._load_json(BASE / "requests/workspace.json")
        cls.node, cls.rust = (matrix._load_json(BASE / f"traces/{side}-workspace.json") for side in ("node", "rust"))
        cls.report = matrix.build_rpc_report(BASE / "traces")
        cls.suite = next(s for s in cls.report["suites"] if s["name"] == ws.SUITE)
        cls.items = {i["request_id"]: i for i in cls.report["items"] if i["suite"] == ws.SUITE}

    def replay_mutation(self, mutate):
        """Exercise the real offline report path, including validation and ticket creation."""
        rust = deepcopy(self.rust)
        mutate(replies(rust))
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for path in (BASE / "traces").glob("*.json"):
                if path.name != "rust-workspace.json":
                    (root / path.name).symlink_to(path)
            matrix._write_json(root / "rust-workspace.json", rust)
            result = matrix.build_rpc_report(root)
        relations = next(s for s in result["suites"] if s["name"] == ws.SUITE)["relations"]
        self.assertEqual(relations, ws.compile_relations(
            dict(reversed(list(matrix._check_rpc_capture(self.node, self.vector, "node").items()))),
            dict(reversed(list(matrix._check_rpc_capture(rust, self.vector, "rust").items()))),
            result["items"][::-1], result["repairs"][::-1], matrix._trace_changes))
        linked = {r["item_id"]: r["workspace_relations"] for r in result["repairs"] if "workspace_relations" in r}
        for sample in result["items"]:
            for paths in linked.get(sample["id"], {}).values():
                self.assertNotEqual(sample["status"], "match")
                self.assertTrue(set(paths) <= {c["path"] for c in sample["changes"]})
        return relations, linked

    def test_isolated_workspace_vector_replays_real_daemons(self):
        captures = [(self.node, matrix.capture_node_trace(matrix.DEFAULT_UPSTREAM, self.vector, timeout=10))]
        binary, messages = os.getenv("PARITY_RUST_DAEMON"), os.getenv("PARITY_CARGO_MESSAGES")
        if binary or messages:
            self.assertTrue(binary and messages, "supply both verified Rust build inputs")
            captures.append((self.rust, matrix.capture_rust_trace(Path(binary), Path(messages), self.vector, timeout=10)))
        for saved, actual in captures:
            with self.subTest(peer=actual["source"]):
                self.assertEqual(actual["workspace_seed"], ws.evidence())
                expected = saved["records"][:2]
                if saved is self.node:
                    expected = matrix.node_replay_expected(expected, matrix.DEFAULT_UPSTREAM)
                self.assertEqual(matrix.compare_trace_records(expected, actual["records"][:2])["count"], 0)
                self.assertNotRegex(json.dumps(actual), r"/home/ubuntu/|paseo-parity-|127\.0\.0\.1:\d+")
                # The Rust storage index iterates randomly seeded shards. Keep the
                # original order in both traces, compare P by ID only on live replay.
                expected, got = deepcopy(saved["records"][2:]), deepcopy(actual["records"][2:])
                if saved is self.rust:
                    for rows in (expected, got):
                        rows[1]["message"]["message"]["payload"]["projects"].sort(key=lambda p: p["projectId"])
                self.assertTrue(matrix._json_dump(expected) == matrix._json_dump(got), "review live Workspace trace drift")

    def test_seed_and_vector_are_exclusive(self):
        self.assertEqual(Counter(i["method"] for i in self.items.values()),
                         {ws.PARENTS: 1, ws.LIST: 15, ws.DETAIL: 3, ws.ARCHIVE: 3})
        self.assertEqual(set(self.items), set(ws.METHODS))
        self.assertEqual(self.suite["vector_sha256"], ws.VECTOR)
        self.assertEqual(self.suite["workspace_seed"], ws.evidence())
        edited = deepcopy(self.vector)
        edited[1]["message"]["subscribe"] = {}
        for vector in (edited, self.vector[:-1], self.vector[::-1], self.vector[:1], self.vector[-1:]):
            with self.assertRaisesRegex(matrix.MatrixError, "Workspace vector"):
                matrix._validate_rpc_vector(vector, 5)
        with self.assertRaisesRegex(matrix.MatrixError, "isolated daemon"):
            matrix.capture_ws_trace("invalid", self.vector)
        for side, subdir in (("Node", "node-home/.paseo"), ("Rust", "rust-home")):
            with tempfile.TemporaryDirectory() as tmp:
                root = Path(tmp)
                with self.assertRaises(ValueError):
                    ws.prepare(root, root / "wrong", side)
                home = root / subdir
                ws.prepare(root, home, side)
                with self.assertRaises(FileExistsError):
                    ws.prepare(root, home, side)
                rows = matrix._load_json(home / "projects/workspaces.json")
                self.assertFalse((home / "agents").exists())
                self.assertEqual([r["workspaceId"] for r in rows if r["background"]], ["BG"])
                self.assertEqual([r["workspaceId"] for r in rows if r["archivedAt"]], ["AR"])
                self.assertTrue(all(Path(r["cwd"]).is_dir() for r in rows))
                with self.assertRaises(ValueError):
                    ws.Recorder(root).observe(None, {"cwd": str(root / "unknown")})

    def test_cursor_lineage_and_live_order_are_not_interchangeable(self):
        source = replies(self.node)
        foreign = matrix._load_json(BASE / "traces/node-directory.json")
        for side in (self.node, self.rust):
            for request, sent in zip(self.vector, side["records"][2::2], strict=True):
                self.assertEqual(matrix._encode_ws_request(request), matrix._encode_ws_request(sent["message"]))
                msg = request["message"]
                key = msg["requestId"]
                if key in ws.CURSOR_FROM:
                    origin = ws.CURSOR_FROM[key]
                    earlier = replies(foreign) if key == "X" else source
                    self.assertEqual(msg["page"]["cursor"], earlier[origin]["payload"]["pageInfo"]["nextCursor"])
                    self.assertEqual(self.items[key]["workspace"]["cursor_from"], {
                        "node_request_id": origin, "suite": "directory" if key == "X" else "workspace",
                        "also_issued_by_rust": True})
        self.assertNotEqual(source["DH"]["payload"]["pageInfo"]["nextCursor"], source["H"]["payload"]["pageInfo"]["nextCursor"])
        for key in ("I", "S", "J", "X"):
            self.assertEqual(self.items[key]["status"], "match")
            self.assertEqual(self.items[key]["rust"]["error_fields"]["code"], "invalid_cursor")
            self.assertNotIn("workspace", self.items[key]["rust"])
        self.assertEqual(self.items["S"]["workspace"]["derive_from"], "T")
        self.assertEqual(self.items["S"]["workspace"]["cursor_from"]["node_request_id"], "H")
        replies(foreign)["dir-first"]["payload"]["error"] = "not a success"
        with self.assertRaisesRegex(matrix.MatrixError, "Agent cursor source"):
            matrix._check_rpc_capture(self.node, self.vector, "node", directory_records=foreign["records"])

    def test_reject_drift_and_ambiguous_success(self):
        for label, mutate in {
            "wrong ID": lambda t, m: m["F"]["payload"].update(requestId="H"),
            "wrong type": lambda t, m: m["T"].update(type="fetch_agents_response"),
            "seed": lambda t, m: t["workspace_seed"].update(sha256="0" * 64),
            "no seed": lambda t, m: t.pop("workspace_seed"),
            "not a count": lambda t, m: m["D"]["payload"]["pageInfo"].update(totalCount=True),
            "no result": lambda t, m: m["LX"]["payload"].pop("workspace"),
            "no empty projects": lambda t, m: m["C"]["payload"].pop("emptyProjects"),
            "foreign item": lambda t, m: m["F"]["payload"]["entries"][0].update(id="unexpected"),
            "error with rows": lambda t, m: m["I"]["payload"].update(entries=[]),
            "forged source": lambda t, m: m["H"]["payload"]["pageInfo"].update(nextCursor="different"),
            "error source": lambda t, m: fail(m["DH"]),
        }.items():
            with self.subTest(label=label), self.assertRaises(matrix.MatrixError):
                trace = deepcopy(self.node)
                mutate(trace, replies(trace))
                matrix._check_rpc_capture(trace, self.vector, "node")

    def test_loader_requires_seed_and_keeps_semantic_times(self):
        trace = deepcopy(self.node)
        trace.pop("workspace_seed")
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "unseeded.json"
            matrix._write_json(path, trace)
            with self.assertRaisesRegex(matrix.MatrixError, "Workspace seed"):
                matrix._read_trace(path)
        for slot in ("F", "L", "R"):
            with self.subTest(slot=slot):
                changed = deepcopy(self.node)
                payload = replies(changed)[slot]["payload"]
                if slot == "R":
                    payload["workspaces"][0]["archivedAt"] = "changed"
                elif slot == "L":
                    payload["workspace"]["createdAt"] = "changed"
                else:
                    payload["entries"][0]["updatedAt"] = "changed"
                self.assertEqual(matrix.compare_trace_records(self.node["records"], changed["records"])["count"], 1)

    def test_changed_order_is_not_a_missing_row_or_overlap(self):
        relations, linked = self.replay_mutation(lambda m: m["H"]["payload"]["entries"].reverse())
        self.assertEqual(relations["name.stitch"]["rust"], {"ok": False, "missing": [], "extra": [], "order_match": False})
        self.assertEqual(relations["name.overlap"]["rust"], {"ok": True, "overlap": []})
        self.assertEqual(linked, {"rpc:workspace:H": {"name.stitch": [ws.PREFIX + "entries/0/id",
                                                                      ws.PREFIX + "entries/1/id"]}})

    def test_ordered_pages_empty_parent_background_and_archive(self):
        self.assertEqual(Counter(i["status"] for i in self.items.values()), {"match": 9, "changed": 13})
        self.assertTrue(all(not rel["repair_ids"] for rel in self.suite["relations"].values()))
        for side in ("upstream", "rust"):
            data = {k: v[side]["workspace"] for k, v in self.items.items() if "workspace" in v[side]}
            self.assertCountEqual(data["P"]["ordered_ids"], ["A", "B", "C"])
            for full, head, tail, ordered in (("D", "DH", "DT", ["A2", "B1", "A1"]), ("F", "H", "T", ["A1", "B1", "A2"])):
                for key, ids in ((full, ordered), (head, ordered[:2]), (tail, ordered[2:])):
                    self.assertEqual(data[key]["ordered_ids"], ids)
                    self.assertEqual(data[key]["empty_project_ids"], [] if key == tail else ["C"])
                    self.assertEqual(data[key]["total_count"], 3)
                    self.assertTrue(self.items[key]["workspace"]["page_info_match"])
            self.assertEqual(data["A"]["ordered_ids"], ["A1", "A2"])
            self.assertEqual(data["C"]["empty_project_ids"], ["C"])
            self.assertEqual(data["C"]["ordered_ids"], [])
            self.assertEqual(data["Q"]["ordered_ids"], ["A2"])
            self.assertEqual(data["L"]["workspace_id"], "A1")
            self.assertEqual(data["LA"], data["LX"])
            self.assertIsNone(data["LA"]["workspace_id"])
            self.assertEqual(data["RI"]["ordered_ids"], ["AR"])
            self.assertEqual(data["RX"]["ordered_ids"], [])
            self.assertEqual(self.suite["relations"]["background.added"][side],
                             {"ok": True, "added": ["BG"], "removed": [], "flagged": ["BG"]})
            self.assertTrue(all(rel[side]["ok"] for rel in self.suite["relations"].values()))

    def test_stitch_and_descriptor_witnesses_only_link_actual_fields_under_permutation(self):
        def edit(m):
            m["F"]["payload"]["entries"][0]["name"] = "edited"
            m["T"]["payload"]["entries"][0] = deepcopy(m["H"]["payload"]["entries"][0])
        relations, linked = self.replay_mutation(edit)
        stitch = relations["name.stitch"]
        self.assertEqual(stitch["inputs"], ["F", "H", "T"])
        self.assertEqual(stitch["rust"], {"ok": False, "missing": ["A2"], "extra": ["A1"], "order_match": False})
        self.assertEqual(stitch["repair_ids"], ["repair:rpc:workspace:T"])
        self.assertEqual(relations["name.overlap"]["rust"]["overlap"], ["A1"])
        self.assertEqual(linked, {
            "rpc:workspace:F": {"lookup.descriptor": [ws.PREFIX + "entries/0/name"]},
            "rpc:workspace:T": {"name.stitch": [ws.PREFIX + "entries/0/id"],
                                "name.overlap": [ws.PREFIX + "entries/0/id"]}})

    def test_error_blocks_stitch_but_not_overlap_and_never_means_empty(self):
        def edit(m):
            fail(m["F"])
            m["T"]["payload"]["entries"] = m["H"]["payload"]["entries"][:1]
            fail(m["RX"])
        relations, linked = self.replay_mutation(edit)
        self.assertEqual(relations["name.stitch"]["rust"], {"ok": None, "blocked_by": ["F"]})
        self.assertEqual(relations["name.overlap"]["inputs"], ["H", "T"])
        self.assertEqual(relations["name.overlap"]["rust"], {"ok": False, "overlap": ["A1"]})
        self.assertEqual(relations["lookup.absent"]["rust"], {"ok": None, "blocked_by": ["RX"]})
        self.assertEqual(set(linked), {"rpc:workspace:F", "rpc:workspace:T", "rpc:workspace:RX"})
        self.assertTrue(relations["default.stitch"]["rust"]["ok"])

    def test_field_selectors_separate_counts_from_ids_and_match_parent_removals(self):
        def edit(m):
            m["H"]["payload"]["pageInfo"]["totalCount"] = 4
            m["T"]["payload"]["entries"].clear()
            m["G"]["payload"]["entries"][2]["background"] = False
        relations, linked = self.replay_mutation(edit)
        self.assertEqual(linked["rpc:workspace:H"], {"name.counts": [ws.PREFIX + "pageInfo/totalCount"]})
        self.assertEqual(linked["rpc:workspace:T"], {"name.stitch": [ws.PREFIX + "entries/0"]})
        self.assertEqual(linked["rpc:workspace:G"], {"background.added": [ws.PREFIX + "entries/2/background"]})
        self.assertFalse(relations["background.added"]["rust"]["ok"])


if __name__ == "__main__":
    unittest.main()
