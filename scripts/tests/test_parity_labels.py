#!/usr/bin/env python3
"""Workspace label lifecycle parity, including journal windows and actual disk projections."""

from collections import Counter
from copy import deepcopy
import io
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest

BASE = Path(__file__).resolve().parents[1] / "parity"
sys.path.insert(0, str(BASE.parents[1]))
try:
    from scripts.parity import matrix, label_behavior as labels
finally:
    sys.path.pop(0)


def responses(trace):
    return {req["requestId"]: record for req, record in labels._pairs(trace)}


def payload(records, key):
    return records[key]["message"]["message"]["payload"]


class LabelParityTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.vector = matrix._load_json(BASE / "requests/labels.json")
        cls.node, cls.rust = (matrix._load_json(BASE / f"traces/{side}-labels.json") for side in ("node", "rust"))
        report = matrix.build_rpc_report(BASE / "traces")
        cls.suite = next(s for s in report["suites"] if s["name"] == labels.SUITE)
        cls.items = {i["request_id"]: i for i in report["items"] if i["suite"] == labels.SUITE}
        cls.summary = cls.suite["labels"]

    def test_isolated_label_lifecycle_replays_real_daemons(self):
        captures = [(self.node, matrix.capture_node_trace(matrix.DEFAULT_UPSTREAM, self.vector, timeout=10))]
        binary, messages = os.getenv("PARITY_RUST_DAEMON"), os.getenv("PARITY_CARGO_MESSAGES")
        if binary or messages:
            self.assertTrue(binary and messages, "supply both verified Rust build inputs")
            captures.append((self.rust, matrix.capture_rust_trace(Path(binary), Path(messages), self.vector, timeout=10)))
        for saved, actual in captures:
            with self.subTest(peer=actual["source"]):
                self.assertEqual(actual["label_seed"], labels.evidence())
                self.assertEqual(actual["label_disk"], saved["label_disk"])
                expected = saved["records"][:2]
                if saved is self.node:
                    expected = matrix.node_replay_expected(expected, matrix.DEFAULT_UPSTREAM)
                self.assertEqual(matrix.compare_trace_records(expected, actual["records"][:2])["count"], 0)
                self.assertTrue(matrix._json_dump(saved["records"][2:]) == matrix._json_dump(actual["records"][2:]),
                                "review live label reply or push drift")
                self.assertNotRegex(json.dumps(actual), r"/home/ubuntu/|paseo-parity-|127\.0\.0\.1:\d+")

    def test_mutations_and_subscriptions_require_the_exact_isolated_vector(self):
        self.assertEqual(self.suite["vector_sha256"], labels.VECTOR)
        self.assertEqual(Counter(row["method"] for row in self.items.values()), {
            labels.LIST: 17, labels.SET: 8, labels.INSPECT: 7, labels.UPDATE: 6, labels.DELETE: 3, labels.RELEASE: 2})
        edited = deepcopy(self.vector)
        next(req for req in edited if req["message"]["requestId"] == "join")["message"]["workspaceId"] = "B1"
        for vector in (edited, self.vector[:-1], self.vector[::-1], self.vector[:1], self.vector[-1:]):
            with self.assertRaisesRegex(matrix.MatrixError, "label vector"):
                matrix._validate_rpc_vector(vector, 5)
        with self.assertRaisesRegex(matrix.MatrixError, "isolated daemon"):
            matrix.capture_ws_trace("invalid", self.vector)
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            home = root / "rust-home"
            with self.assertRaises(ValueError):
                labels.prepare(root, root / "wrong", "Rust")
            labels.prepare(root, home, "Rust")
            self.assertEqual(labels._read_disk(home), labels.INITIAL)
            with self.assertRaises(FileExistsError):
                labels.prepare(root, home, "Rust")
            with self.assertRaisesRegex(matrix.MatrixError, "reviewed vector"):
                matrix.capture_ws_trace("invalid", [matrix._probe_hello("unused"), *edited],
                                        isolated=True, recorder=labels.Recorder(home))

    def test_same_nonempty_seed_distinguishes_empty_snapshot_from_rejected_operations(self):
        for trace in (self.node, self.rust):
            self.assertEqual(trace["label_disk"]["seed"], labels.INITIAL)
        for side, matches in (("upstream", True), ("rust", False)):
            self.assertEqual(self.summary[side]["snapshot_matches_disk"], dict.fromkeys(labels.SNAPSHOTS, matches))
            self.assertEqual(self.summary[side]["disk_checkpoints"], 23)
        for row in self.items.values():
            if row["method"] == labels.LIST:
                result = row["rust"]["label_result"]
                self.assertEqual(result["labels"], [])
                self.assertEqual(result["sync"], {"generation": labels.GENERATION, "headSeq": 0,
                                                  "mode": "snapshot", "removals": []})
                self.assertEqual(row["status"], "changed")
            elif row["method"] != labels.RELEASE:
                self.assertEqual(row["rust"]["error_fields"]["code"], "UNSUPPORTED_REQUEST")
                self.assertNotIn("label_result", row["rust"])
                self.assertEqual(row["status"], "changed" if row["upstream"]["error_fields"] else "unsupported")
        self.assertEqual(self.summary["rust"]["disk_transitions"], {})
        self.assertEqual(Counter(i["status"] for i in self.items.values()),
                         {"match": 2, "changed": 24, "unsupported": 17})

    def test_assignment_normalization_conflicts_and_archived_counts(self):
        replies = responses(self.node)
        expected = {"count-seed": 3, "count-joined": 4, "count-absent": 0, "recolor": 0, "rename": 3,
                    "noop": 0, "count-old": 0, "count-new": 3, "delete": 1, "delete-again": 0,
                    "after-release": 3, "count-deleted": 0}
        for key, count in expected.items():
            self.assertEqual(self.items[key]["upstream"]["label_result"]["affectedWorkspaceCount"], count)
        self.assertEqual(payload(replies, "existing")["label"], {"name": "Needs Review", "color": "sky"})
        self.assertEqual(payload(replies, "repeat")["label"], {"name": "Ship It", "color": "orange"})
        self.assertEqual(payload(replies, "leave")["workspaceLabels"], [])
        self.assertEqual({k: i["upstream"]["error_fields"]["code"] for k, i in self.items.items()
                          if i["upstream"]["error_fields"]}, {
            "absent": "workspace_not_found", "archived": "workspace_not_found", "count-blank": "label_name_empty",
            "blank": "label_name_empty", "empty-name": "label_name_empty", "collision": "label_name_taken",
            "unknown": "label_not_found"})
        disk = self.node["label_disk"]
        self.assertEqual(disk["repeat"], disk["collision"])
        self.assertEqual(disk["rename"]["assignments"], {"AR": ["In Progress"], "BG": ["In Progress"],
                                                       "A1": ["Stable", "In Progress"], "A2": ["Ship It"]})
        self.assertEqual(disk["end"]["assignments"], {"A1": ["Stable"]})
        changes = self.summary["upstream"]["disk_transitions"]
        self.assertEqual(set(changes), {"join", "leave", "create", "recolor", "rename", "delete", "after-release"})
        self.assertFalse(changes["join"]["catalog_changed"])
        self.assertEqual(changes["recolor"]["assignments_changed"], [])
        self.assertEqual(changes["rename"]["assignments_changed"], ["A1", "BG", "AR"])

    def test_generation_binding_and_compaction_against_full_snapshot(self):
        node = responses(self.node)
        recorder = labels.Recorder(Path("unused"))
        request = next(r for r in self.vector if r["message"]["requestId"] == "rename-only")
        with self.assertRaises(ValueError):
            recorder.bind(request)
        recorder.generations.append("local-only")
        self.assertEqual(recorder.bind(request)["message"]["sync"], {"generation": "local-only", "afterSeq": 2})
        self.assertEqual(request["message"]["sync"]["generation"], labels.GENERATION)
        for key in ("stale", "future"):
            self.assertEqual(payload(node, key)["labels"], labels.INITIAL["catalog"])
            self.assertEqual(payload(node, key)["sync"]["mode"], "snapshot")
        self.assertEqual(payload(node, "rename-only")["sync"]["removals"], [{"name": "Needs Review", "seq": 3}])
        self.assertEqual(payload(node, "renamed")["sync"]["removals"], [])
        self.assertEqual(payload(node, "from-create")["sync"]["removals"], [{"name": "Ship It", "seq": 4}])
        self.assertEqual(payload(node, "from-seed")["sync"]["removals"], [])
        self.assertEqual(payload(node, "end")["sync"]["headSeq"], 5)
        cases = self.summary["upstream"]["catch_up"]
        self.assertEqual(Counter(c["status"] for c in cases.values()), {"different": 4, "equal": 5})
        for key in ("renamed", "from-create", "from-seed", "end-changes"):
            self.assertEqual(cases[key]["extra"], ["Needs Review"])
        self.assertEqual(cases["rename-only"]["status"], "equal")
        self.assertEqual(Counter(c["reason"] for c in self.summary["rust"]["catch_up"].values()),
                         {"cursor_not_issued": 3, "snapshot_fallback": 6})

    def test_catch_up_blocks_ambiguous_windows_and_compares_colors(self):
        for field, change, reason in (
            ("sync", {"headSeq": 4}, "inconsistent_window"), ("sync", {"generation": "<generation:2>"}, "inconsistent_window"),
            ("sync", {"mode": "snapshot"}, "snapshot_fallback"), ("labels", "duplicate", "duplicate_key"),
        ):
            trace = deepcopy(self.node)
            data = payload(responses(trace), "rename-only")
            if field == "sync":
                data[field].update(change)
            else:
                data[field] *= 2
            self.assertEqual(labels.summary(trace)["catch_up"]["rename-only"]["reason"], reason)
        trace = deepcopy(self.node)
        payload(responses(trace), "rename-only")["labels"][0]["color"] = "red"
        self.assertEqual(labels.summary(trace)["catch_up"]["rename-only"]["changed"], ["In Progress"])

    def test_bounded_subscription_frames_keep_reply_identity(self):
        node = responses(self.node)
        self.assertEqual(self.summary["upstream"]["event_seqs_before"], {
            "create": [1], "recolor": [2], "rename": [3], "delete": [4]})
        self.assertEqual(self.summary["rust"]["event_seqs_before"], {})
        self.assertNotIn("subscriptionId", self.items["subscribe"]["upstream"]["label_result"])
        self.assertEqual(self.items["subscribe"]["rust"]["label_result"]["subscriptionId"], labels.SUBSCRIPTION)
        self.assertEqual(self.items["rename"]["upstream"]["events_before"][0]["previousName"], "Needs Review")
        for key in ("release", "release-again"):
            self.assertEqual(self.items[key]["status"], "match")

        def frame(value):
            data = json.dumps(value).encode()
            return b"\x81\x7e" + len(data).to_bytes(2, "big") + data if len(data) >= 126 else bytes([129, len(data)]) + data

        event = frame(node["rename"]["events_before"][0])
        reply = frame(node["rename"]["message"])
        for data, enabled in ((event + reply, False), (event * 5 + reply, True),
                              (event + frame(node["recolor"]["message"]), True)):
            with self.assertRaises(matrix.MatrixError):
                matrix._read_ws_exchange(io.BytesIO(data), object(), "rename", False, label_events=enabled)

    def test_offline_replay_rejects_invalid_label_evidence(self):
        mutations = [
            lambda trace, r: trace.pop("label_seed"),
            lambda trace, r: trace["label_disk"].pop("join"),
            lambda trace, r: trace["label_disk"]["seed"]["assignments"].update(unrelated=[]),
            lambda trace, r: payload(r, "seed")["sync"].update(headSeq=False),
            lambda trace, r: payload(r, "after-conflict")["sync"].update(headSeq=2),
            lambda trace, r: payload(r, "colored")["sync"].update(generation="<generation:3>"),
            lambda trace, r: payload(r, "rename").update(affectedWorkspaceCount=True),
            lambda trace, r: r["create"].pop("events_before"),
            lambda trace, r: r["rename"].update(events_before=r["rename"]["events_before"] * 5),
        ]
        for field in ({"requestId": "create"}, {"seq": True}, {"kind": "other"}, {"subscriptionId": "wrong"}):
            mutations.append(lambda trace, r, patch=field: r["create"]["events_before"][0]["message"]["payload"].update(patch))
        for index, mutate in enumerate(mutations):
            trace = deepcopy(self.node)
            mutate(trace, responses(trace))
            with self.subTest(index=index), self.assertRaises(matrix.MatrixError):
                matrix._check_rpc_capture(trace, self.vector, "node")
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "no-seed.json"
            matrix._write_json(path, self.node["records"])
            with self.assertRaisesRegex(matrix.MatrixError, "missing label seed"):
                matrix._read_trace(path)
