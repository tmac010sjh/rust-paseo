"""Budget boundary tests, also run before every real daemon verification."""

import unittest

from series import ALLOWED, BUCKETS, inspect_scrape, summarize
import contract
from contract import ContractError, PREFIX


def exposition(*optional):
    lines = []
    for family, kind in contract.TYPES.items():
        if family in contract.PROCESS and family not in optional:
            continue
        lines.extend([f"# HELP {PREFIX}{family} Example", f"# TYPE {PREFIX}{family} {kind}"])
        lines.extend(f"{PREFIX}{key} 0" for key in contract.series(family))
    return "\n".join(lines) + "\n"


class SeriesTests(unittest.TestCase):
    def test_pinned_budget_and_value_churn(self):
        text = exposition(*contract.PROCESS)
        changed = text.replace("active_sessions 0", "active_sessions 12")
        result = summarize([inspect_scrape(t)[1] for t in (text, changed, text)])
        self.assertEqual(len(ALLOWED), 13)
        self.assertEqual(BUCKETS, {f'{{le="{v}"}}' for v in (1, 5, 10, 25, 50, 100, 250, 1000, "+Inf")})
        self.assertEqual(result["total"], {"budget": 29, "baseline": 29, "peak": 29,
                                          "final": 29, "drop_from_peak": 0, "unique": 29})
        for name, row in result["metrics"].items():
            bucket = name.endswith("_bucket")
            self.assertEqual(row["dimensions"], ["le"] if bucket else [])
            self.assertEqual(row["peak"], 9 if bucket else 1)

    def test_optional_gauges_have_distinct_peaks_and_can_disappear(self):
        texts = [exposition(), exposition("process_rss_bytes"), exposition("process_open_fds"), exposition()]
        result = summarize([inspect_scrape(t)[1] for t in texts])
        self.assertEqual(result["total"], {"budget": 29, "baseline": 27, "peak": 28,
                                          "final": 27, "drop_from_peak": 1, "unique": 29})
        for name in contract.PROCESS:
            self.assertEqual(result["metrics"][PREFIX + name]["drop_from_peak"], 1)

    def test_tenth_bucket_exceeds_budget_even_with_optional_gauges_absent(self):
        extra = f'{PREFIX}request_duration_milliseconds_bucket{{le="2000"}} 0\n'
        with self.assertRaisesRegex(ContractError, "^series_budget$"):
            inspect_scrape(exposition() + extra)

    def test_same_size_leaks_are_rejected_without_echo(self):
        for labels in ('{path="/tmp/private tenant"}', '{project_id="prj_123"}',
                       '{client_id="bench-123"}', '{session="session-123"}',
                       '{le="request-123"}', '{le="1",tenant="abc"}', '{le="2"}'):
            with self.subTest(labels=labels), self.assertRaisesRegex(ContractError, "^label_set$"):
                inspect_scrape(exposition().replace('{le="1"}', labels, 1))
        for suffix in ("queue_depth", "storage_operations_total", "milliseconds_count", "milliseconds_sum"):
            with self.subTest(suffix=suffix), self.assertRaisesRegex(ContractError, "^label_set$"):
                inspect_scrape(exposition().replace(suffix + " 0", suffix + '{le="1"} 0'))

    def test_bad_names_duplicates_and_contract_violations(self):
        text = exposition()
        line = PREFIX + "queue_depth 0\n"
        for invalid in (text + line, text.replace(line, ""), text.replace(line, line.replace("0", "-1")),
                        text.replace(line, line.replace("depth", "depth_prj_123")),
                        text.replace('{le="5"}', '{le="1"}', 1)):
            with self.assertRaises(ContractError):
                inspect_scrape(invalid)
        with self.assertRaises(ContractError):
            summarize([])


if __name__ == "__main__":
    unittest.main()
