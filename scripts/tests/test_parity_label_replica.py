"""Run upstream's actual offline label replica, not a Python clone of its reducer."""
from copy import deepcopy
from pathlib import Path
import sys
import tempfile
import unittest

BASE = Path(__file__).resolve().parents[1] / "parity"
sys.path.insert(0, str(BASE.parents[1]))
try:
    from scripts.parity import label_behavior as labels, label_replica as replica, matrix as m
finally:
    sys.path.pop(0)


class ReplicaTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.report = replica.build()
        cls.trace = m._load_json(BASE / "traces/node-labels.json")
        cls.vector = m._load_json(BASE / "requests/labels.json")

    def test_real_factories_replay_and_link_to_existing_pairs(self):
        self.assertEqual(m._json_dump(self.report).encode(), (BASE / "label-replica-report.json").read_bytes())
        modules = self.report["web_ui"]["modules"]
        self.assertEqual([m["id"] for m in modules if m["executed"]], [595, 2872])
        self.assertEqual([m["id"] for m in modules if not m["executed"]], [2868])
        rpc = m._load_json(BASE / "rpc-report.json")
        ids = {item["id"] for item in rpc["items"] if item["suite"] == "labels"}
        for side in ("node", "rust"):
            for window in self.report[side]["windows"].values():
                self.assertIn(window["sample_id"], ids)
            for steps in self.report[side]["push_schedules"].values():
                self.assertTrue(all(step["sample_id"] in ids for step in steps))
        self.assertEqual(self.report["rust"]["counts"], {"blocked": 9})
        self.assertEqual(self.report["rust"]["push_schedules"], {})

    def test_old_name_survives_even_when_cursor_matches(self):
        windows = self.report["node"]["windows"]
        self.assertEqual(self.report["node"]["counts"], {"equal": 5, "different": 4})
        self.assertTrue(all(w["cursor_equal"] for w in windows.values()))
        self.assertTrue(windows["rename-only"]["catalog_equal"])
        self.assertFalse(windows["rename-only"]["order_equal"])
        self.assertCountEqual(self.report["review_ids"], ["rpc:labels:" + key for key in
                              ("renamed", "from-create", "from-seed", "end-changes")])
        model = labels.summary(self.trace)["catch_up"]
        for key, window in windows.items():
            self.assertEqual(window["catalog_equal"], model[key]["status"] == "equal")
            if not window["catalog_equal"]:
                self.assertEqual(window["extra"], [{"name": "Needs Review", "color": "sky"}])
                self.assertIsNone(window["order_equal"])

    def test_live_order_duplicate_and_gap_recovery_are_distinct(self):
        schedules = self.report["node"]["push_schedules"]
        updates = schedules["continuous"][2:]
        self.assertEqual([row["after_seq"] for row in updates], [1, 2, 3, 4])
        self.assertTrue(all(row["accepted"] and row["catalog_equal"] and row["cursor_equal"] for row in updates))
        self.assertEqual([row["order_equal"] for row in updates], [True, True, False, False])
        duplicate = schedules["duplicate"][2]
        self.assertFalse(duplicate["accepted"])
        self.assertTrue(duplicate["unchanged"])
        self.assertTrue(schedules["duplicate"][3]["catalog_equal"])
        delta, full = schedules["gap_delta"], schedules["gap_snapshot"]
        self.assertEqual(delta[:2], full[:2])
        self.assertFalse(delta[1]["accepted"])
        self.assertTrue(delta[1]["unchanged"])
        self.assertEqual([step["after_seq"] for step in delta], [1, 1, 3, 4, 4])
        self.assertEqual([step["catalog_equal"] for step in delta[2:]], [False, False, True])
        self.assertTrue(all(step["catalog_equal"] for step in full[2:]))

    def test_no_fallback_for_unreviewed_web_bundle(self):
        server = m._load_json(BASE / "contracts.json")["upstream"]["packages"]["server"]
        with tempfile.TemporaryDirectory() as root:
            file = Path(root) / replica.BUNDLE
            file.parent.mkdir(parents=True)
            file.write_text("not the reviewed bundle")
            with self.assertRaisesRegex(m.MatrixError, "source or replay rejected"):
                replica.run_worker(Path(root), server, {})
        with self.assertRaisesRegex(m.MatrixError, "ambiguous"):
            replica.run_worker(m.DEFAULT_UPSTREAM, {**server, "files": server["files"] * 2}, {})

    def test_reject_drift_in_snapshot_window_or_push_sequence(self):
        for change in (lambda rows: rows["create"].update(events_before=[]),
                       lambda rows: rows["rename"]["events_before"][0]["message"]["payload"].update(seq=2),
                       lambda rows: rows["renamed"]["message"]["message"]["payload"]["sync"].update(headSeq=4),
                       lambda rows: rows["end"]["message"]["message"]["payload"]["labels"].clear()):
            trace = deepcopy(self.trace)
            change({r["requestId"]: row for r, row in labels._pairs(trace)})
            with self.assertRaises(m.MatrixError):
                replica.inputs(trace, "node", self.vector)
