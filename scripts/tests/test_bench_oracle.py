"""Offline differential comparison checks; actual Node Oracle runs separately."""

import copy
import json
from pathlib import Path
import sys
import tempfile
import unittest

SCRIPTS = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(SCRIPTS))
from bench_high_concurrency_oracle import (DEFAULT_NODE_ROOT, LATEST_NODE_ROOT, compare_results,
                                           index_results, invoke, load_corpus, node_reference)


class OracleTests(unittest.TestCase):
    def setUp(self):
        self.corpus = [
            {"id": "valid", "expected_accept": True, "message": {"type": "ping", "requestId": "test"}},
            {"id": "invalid", "expected_accept": False, "message": {"type": "unknown"}},
        ]
        self.results = [
            {"id": "valid", "accepted": True, "normalized": {"type": "ping", "requestId": "test"}},
            {"id": "invalid", "accepted": False},
        ]

    def index(self, items):
        return index_results("\n".join(json.dumps(item) for item in items), self.corpus)

    def test_historical_and_latest_roots_never_change_the_expected_version(self):
        self.assertEqual(node_reference(False), ('0.18.2', DEFAULT_NODE_ROOT))
        self.assertEqual(node_reference(True), ('0.21.0', LATEST_NODE_ROOT))
        self.assertNotEqual(DEFAULT_NODE_ROOT, LATEST_NODE_ROOT)
        self.assertEqual(node_reference(True, DEFAULT_NODE_ROOT), ('0.21.0', DEFAULT_NODE_ROOT))

    def test_differences_match_ids_even_when_output_order_differs(self):
        reference = self.index(self.results)
        candidate = self.index(list(reversed(self.results)))
        self.assertEqual(compare_results(reference, candidate), [])
        candidate["invalid"] = {"id": "invalid", "accepted": True, "normalized": {}}
        self.assertEqual(compare_results(reference, candidate),
                         [{"id": "invalid", "reason": "acceptance_mismatch"}])

    def test_normalized_output_differences_are_not_ignored(self):
        reference = self.index(self.results)
        candidate = copy.deepcopy(reference)
        candidate["valid"]["normalized"]["requestId"] = "changed"
        self.assertEqual(compare_results(reference, candidate),
                         [{"id": "valid", "reason": "normalized_message_mismatch"}])

    def test_boolean_and_number_are_different_json_types(self):
        reference = self.index(self.results)
        reference["valid"]["normalized"]["value"] = True
        candidate = copy.deepcopy(reference)
        candidate["valid"]["normalized"]["value"] = 1
        self.assertEqual(len(compare_results(reference, candidate)), 1)

    def test_numeric_representation_does_not_matter(self):
        reference = self.index(self.results)
        reference["valid"]["normalized"]["value"] = [1, {"seq": 2}]
        candidate = copy.deepcopy(reference)
        candidate["valid"]["normalized"]["value"] = [1.0, {"seq": 2.0}]
        self.assertEqual(compare_results(reference, candidate), [])

    def test_validator_cannot_omit_duplicate_or_invent_cases(self):
        for items in (self.results[:1], self.results + [self.results[0]],
                      self.results + [{"id": "extra", "accepted": False}],
                      [{"id": [], "accepted": False}],
                      [{"id": "valid", "accepted": 1}],
                      [{"id": "valid", "accepted": True, "normalized": []}]):
            with self.subTest(items=items), self.assertRaises(ValueError):
                self.index(items)

    def test_corpus_rejects_duplicate_ids_and_missing_expectations(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "corpus.json"
            for corpus in ([], self.corpus + self.corpus[:1],
                           [{"id": "x", "message": {}, "expected_accept": 1}]):
                path.write_text(json.dumps(corpus))
                with self.assertRaises(ValueError):
                    load_corpus(path)

    def test_committed_corpus_contains_all_load_operations_and_negative_cases(self):
        corpus = load_corpus(SCRIPTS / "fixtures/high_concurrency_requests.json")
        types = {case["message"]["type"] for case in corpus if case["expected_accept"]}
        self.assertTrue({"fetch_agent_timeline_request", "fetch_agent_request", "project.list.request",
                         "fetch_workspaces_request", "agent.timeline.set_subscription.request"} <= types)
        self.assertGreaterEqual(sum(not case["expected_accept"] for case in corpus), 8)


class OracleProcessTests(unittest.IsolatedAsyncioTestCase):
    async def test_candidate_jsonl_process_contract_and_nonzero_exit(self):
        corpus = [{"id": "case", "expected_accept": True, "message": {"type": "ping"}}]
        source = (
            "import sys,json\n"
            "for line in sys.stdin:\n"
            " x=json.loads(line)\n"
            " print(json.dumps({'id':x['id'],'accepted':True,'normalized':x['message']}))\n"
        )
        result = await invoke([sys.executable, "-B", "-c", source], corpus)
        self.assertEqual(result["case"]["normalized"], {"type": "ping"})
        with self.assertRaises(RuntimeError):
            await invoke([sys.executable, "-B", "-c", "raise SystemExit(3)"], corpus)


if __name__ == "__main__":
    unittest.main()
