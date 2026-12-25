"""A recognized local path, matching WS declaration and matching response are separate claims."""
from collections import Counter
from copy import deepcopy
import unittest

from scripts.parity import config_paths as paths, matrix as m

BASE = paths.BASE


class ConfigPathTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.contracts = m._load_json(BASE / "contracts.json")
        cls.snapshot = m._load_json(BASE / "config-paths.json")
        cls.rpc = m._load_json(BASE / "rpc-report.json")
        cls.rows = paths.schema_index(cls.snapshot, cls.contracts, cls.rpc)

    def test_real_persisted_schema_and_getter_on_empty_object(self):
        probed = paths.capture(m.DEFAULT_UPSTREAM, self.contracts)
        self.assertEqual(m._json_dump(probed), (BASE / "config-paths.json").read_text())
        self.assertEqual(len(self.rows), 117)
        self.assertEqual(self.rows["agents.skills.selection"]["schema_node"], "union")
        self.assertEqual(self.rows["agents.skills.selection.skills"]["schema_node"], "array")
        self.assertEqual(self.rows["plugins"]["schema_node"], "record")
        # Static path lookup does not iterate records, arrays or transformed provider data.
        for name in ("plugins", "agents.providers", "agents.skills.selection.skills", "daemon.agentProfiles"):
            self.assertFalse(any(p.startswith(name + ".") for p in self.rows))

    def test_full_wire_paths_keep_request_and_response_directions_separate(self):
        get, patch, saved = ("get_daemon_config_response", "set_daemon_config_request",
                             "set_daemon_config_response")
        self.assertEqual(Counter(k for row in self.rows.values() for k in row["wire_candidates"]),
                         {get: 63, patch: 56, saved: 63})
        self.assertEqual(self.rows["daemon.tools.groups.orchestration"]["wire_candidates"], {
            get: "payload.config.tools.groups.orchestration", patch: "config.tools.groups.orchestration",
            saved: "payload.config.tools.groups.orchestration"})
        self.assertEqual(self.rows["daemon.git.maxProcessConcurrency"]["wire_candidates"], {
            get: "payload.config.git.maxProcessConcurrency",
            saved: "payload.config.git.maxProcessConcurrency"})
        self.assertEqual(self.rows["daemon.hostnames"]["wire_candidates"], {
            get: "payload.config.hostnames", saved: "payload.config.hostnames"})
        self.assertFalse(self.rows["daemon.allowedHosts"]["wire_candidates"])
        for name in ("daemon.serviceProxy.enabled", "agents.metadataGeneration.providers", "agents.providers"):
            self.assertFalse(self.rows[name]["wire_candidates"], name)
        self.assertEqual(self.rows["app.baseUrl"]["wire_candidates"], {
            get: "payload.config.app.baseUrl", saved: "payload.config.app.baseUrl"})

    def test_flag_reply_values_and_events_are_not_whole_rpc_matches(self):
        only = [p for p, row in self.rows.items() if "ws_boolean_sample_ids" in row]
        self.assertEqual(only, ["daemon.autoArchiveAfterMerge"])
        links = self.rows[only[0]]["ws_boolean_sample_ids"]
        self.assertEqual(links, {
            "reply": {"equal": ["rpc:config:config-initial", "rpc:config:config-restored"],
                      "different": ["rpc:config:config-enabled", "rpc:config:config-reloaded"],
                      "upstream_only": ["rpc:config:config-enable", "rpc:config:config-restore"]},
            "events_before": {"upstream_only": ["rpc:config:config-enable", "rpc:config:config-reload",
                                                "rpc:config:config-restore"]}})
        statuses = {r["id"]: r["status"] for r in self.rpc["items"]}
        for sample in links["reply"]["equal"]:
            self.assertEqual(statuses[sample], "changed")
        # Never conflate false with zero, null or a redacted value.
        row = deepcopy(next(r for r in self.rpc["items"] if r["id"] == links["reply"]["equal"][0]))
        for value in (0, None, "<redacted>"):
            row["rust"]["config"]["autoArchiveAfterMerge"] = value
            with self.assertRaisesRegex(m.MatrixError, "non-boolean"):
                paths.flag_witnesses({"items": [row]})

    def test_only_explicit_config_arguments_count_toward_cli_path_coverage(self):
        report = m._load_json(BASE / "cli-config-report.json")
        index = paths.index(self.snapshot, self.contracts, report, self.rpc)
        self.assertEqual(index, m._load_json(BASE / "coverage-report.json")["persisted_config"])
        self.assertEqual(index["summary"], {
            "fixed_paths": 117, "direct_cli_paths": 7, "direct_cli_results": {"unsupported": 27},
            "direct_node_outcomes": {"read": 7, "saved": 16, "rejected": 4},
            "wire_candidates": {"get_daemon_config_response": 63, "set_daemon_config_request": 56,
                                "set_daemon_config_response": 63}})
        other = index["other_cli_sample_ids"]
        self.assertEqual({k: len(v) for k, v in other.items()}, {
            "path_rejected": 6, "root_read": 3, "argument_rejected": 3})
        seen = [sample for group in other.values() for sample in group]
        for name, row in index["paths"].items():
            groups = row.get("sample_ids_by_node_outcome", {})
            for outcome, samples in groups.items():
                for sample in samples:
                    item = next(i for i in report["items"] if i["id"] == sample)
                    self.assertEqual((item["args"][0], item["upstream"]["outcome"]), (name, outcome))
                    seen.append(sample)
        self.assertCountEqual(seen, [r["id"] for r in report["items"]])
        # A git object replacement writes this child, but no command targeted it directly.
        self.assertNotIn("sample_ids_by_node_outcome", index["paths"]["daemon.git.maxProcessesPerSecond"])
        self.assertNotIn("sample_ids_by_node_outcome", index["paths"]["daemon.listen"])
        next(i for i in report["items"] if i["variant"] == "integer")["args"] = ["daemon.missing"]
        with self.assertRaisesRegex(m.MatrixError, "unrecognized direct"):
            paths.index(self.snapshot, self.contracts, report, self.rpc)

    def test_offline_index_rejects_foreign_or_partial_inventory(self):
        for mutate in (lambda s: s["paths"].pop("daemon.allowedHosts"),
                       lambda s: s["paths"].update({"daemon.git.missing": "boolean"}),
                       lambda s: s["source"].update(server_sha256="0" * 64),
                       lambda s: s.update(values={})):
            snapshot = deepcopy(self.snapshot)
            mutate(snapshot)
            with self.assertRaises(m.MatrixError):
                paths.checked_paths(snapshot, self.contracts)
        contracts = {**self.contracts, "ws": {"interfaces": [s for s in self.contracts["ws"]["interfaces"]
                                                           if s["wire"] != "set_daemon_config_request"]}}
        with self.assertRaisesRegex(m.MatrixError, "missing daemon config"):
            paths.schema_index(self.snapshot, contracts, self.rpc)
