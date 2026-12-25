"""Exercise stopped-home config CLI evidence without confusing it with running-daemon RPCs."""
from collections import Counter
from copy import deepcopy
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

from scripts.parity import config_cli as config, matrix as m

BASE = Path(m.__file__).parent


class ConfigCliTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.packages = m._load_json(BASE / "contracts.json")["upstream"]["packages"]
        cls.node = m._load_json(BASE / "traces/node-cli-config.json")
        cls.observed = {r["id"].split("daemon.config.")[1]: r for r in cls.node["records"]}

    def test_only_reviewed_local_commands_and_preseeded_edits(self):
        self.assertEqual(config.vector_hash(), config.REVIEWED)
        self.assertEqual(config.PREFIX, ["--json", "--home", "<home>", "daemon", "config"])
        self.assertEqual(len({case["id"] for case in config.cases()}), 39)
        for case in config.cases():
            self.assertEqual(case["path"][:2], ["daemon", "config"])
            self.assertIn(case["path"][2], ("get", "set", "unset"))
            self.assertTrue(all(not arg.startswith("-") or arg == "--string" for arg in case["args"]))
            if case["fixture"] == "empty":
                self.assertEqual(case["path"][2], "get")
            else:
                self.assertEqual(config.configured(case)["daemon"]["listen"], "127.0.0.1:0")
        config.check_trace(self.node, "node", self.packages)
        with self.assertRaisesRegex(m.MatrixError, "both captures"):
            config.replay({"node": self.node})
        if os.getenv("PARITY_LIVE_NODE_CLI") == "1":
            self.assertEqual(config.capture(m.DEFAULT_UPSTREAM), {"node": self.node})

    def test_configured_get_keeps_missing_false_and_legacy_distinct(self):
        rows = self.observed
        self.assertEqual(rows["get:empty"]["output"], {"source": "configured", "path": None, "set": True, "value": {}})
        for name in ("empty-field", "absent", "alias"):
            output = rows["get:" + name]["output"]
            self.assertIs(output["set"], False)
            self.assertNotIn("value", output)
        self.assertIs(rows["get:boolean"]["output"]["value"], False)
        self.assertIs(rows["get:boolean"]["output"]["set"], True)
        self.assertEqual(rows["get:bom"]["output"], rows["get:integer"]["output"])
        self.assertEqual(rows["get:canonical"]["output"]["value"], ["test.invalid"])
        self.assertNotIn("allowedHosts", rows["get:legacy-root"]["output"]["value"]["daemon"])

    def test_saves_include_full_persistence_and_independent_root_readback(self):
        saved = {}
        for name, row in self.observed.items():
            if row["outcome"] != "saved":
                self.assertEqual(row["file"], "unchanged")
                self.assertNotIn("readback", row)
                continue
            self.assertEqual(row["file"], "verified-0600")
            self.assertEqual(row["readback"], {"path": None, "source": "configured", "set": True, "value": row["persisted"]})
            self.assertIs(row["output"]["applied"], False)
            self.assertEqual(row["output"]["nextCommand"], 'paseo daemon start --home "<home>"')
            saved[name] = row["persisted"]["daemon"]
        self.assertEqual(len(saved), 16)
        self.assertEqual(saved["set:literal"], saved["set:quoted"])
        self.assertEqual(saved["set:literal"]["appendSystemPrompt"], "true")
        self.assertEqual(saved["set:replace"]["git"], {"maxProcessesPerSecond": 5})
        self.assertEqual(saved["set:alias"]["hostnames"], ["other.invalid"])
        self.assertEqual(saved["set:shadowed"]["hostnames"], ["test.invalid"])
        self.assertEqual(saved["unset:alias"], saved["set:shadowed"])
        self.assertNotIn("hostnames", saved["unset:canonical"])
        self.assertEqual(saved["unset:missing-parent"]["tools"], {"groups": {}})
        self.assertEqual(saved["unset:leaf"]["git"], {})
        self.assertNotIn("git", saved["unset:parent"])

    def test_rejections_distinguish_parser_path_and_value_errors_without_stack_data(self):
        self.assertEqual(Counter(row["outcome"] for row in self.node["records"]),
                         {"missing-path": 2, "missing-value": 1, "read": 10, "saved": 16, "rejected": 10})
        for name, row in self.observed.items():
            if row["outcome"].startswith("missing-"):
                self.assertEqual((row["format"], row["code"], row["exit"]), ("commander", None, 1))
            if row["outcome"] == "rejected":
                self.assertEqual((row["format"], row["code"], row["exit"]), ("json", "UNKNOWN_ERROR", 1))
                self.assertNotIn("details", row)
                prefix = {"invalid": "Invalid configuration path:", "unknown": "Unknown configuration path:"}
                self.assertTrue(row["message"].startswith(prefix.get(name.split(":")[1], "[Config] Invalid config to save:")))

    def test_paired_report_does_not_count_unsupported_as_a_validation_error(self):
        report = config.report(BASE / "traces")
        self.assertEqual(m._json_dump(report), (BASE / "cli-config-report.json").read_text())
        self.assertEqual(report["summary"]["results"], {"unsupported": 39})
        self.assertEqual(report["summary"]["readback_controls"], {"node": 16, "rust": 0})
        self.assertEqual({r["id"].split(":")[-1]: len(r["item_ids"]) for r in report["repairs"]}, {
            "arguments": 3, "paths": 6, "values": 4, "get": 7, "set": 7, "unset": 5, "aliases": 7})
        for repair in report["repairs"]:
            for target in repair["targets"]:
                self.assertTrue((BASE.parents[1] / target).is_file(), target)
        for item in report["items"]:
            rust = item["rust"]
            self.assertEqual((rust["exit"], rust["format"], rust["code"], rust["file"]), (2, "clap", None, "unchanged"))
            changes = {c["path"]: c["status"] for c in item["changes"]}
            self.assertEqual(changes["/outcome"], "changed")
            if item["upstream"]["outcome"] == "saved":
                self.assertEqual(changes["/readback"], "missing")
                self.assertEqual(changes["/persisted"], "missing")
            if item["upstream"]["outcome"] == "rejected":
                self.assertEqual(changes["/code"], "changed")
                self.assertEqual(changes["/message"], "missing")

    def test_rust_capture_requires_a_verified_pair_and_a_closed_diagnostic(self):
        for binary, log in ((None, Path("unused")), (Path("unused"), None)):
            with self.assertRaisesRegex(m.MatrixError, "both Rust build inputs"):
                config.capture(m.DEFAULT_UPSTREAM, binary, log)
        for mutate in (lambda t: t["source"].pop("source_revision"),
                       lambda t: t["records"][0].update(file="verified-0600"),
                       lambda t: t["records"][0].update(exit=1),
                       lambda t: t["records"][0].update(code="UNKNOWN_ERROR"),
                       lambda t: t["records"][0].update(message="unexpected")):
            rust = m._load_json(BASE / "traces/rust-cli-config.json")
            mutate(rust)
            with self.assertRaises(m.MatrixError):
                config.replay({"node": self.node, "rust": rust})

    def test_replay_rejects_mixed_oracles_widened_payloads_and_false_as_zero(self):
        for mutate in (lambda t: t["source"].update(oracle=config.cli.ORACLE),
                       lambda t: t["source"].update(vector_sha256="0" * 64),
                       lambda t: t["records"].reverse(), lambda t: t["records"].pop(),
                       lambda t: t["records"][1]["output"].update(value=None),
                       lambda t: t["records"][1]["output"].update(set=0),
                       lambda t: t["records"][-1].update(details="unexpected"),
                       lambda t: t["records"][10]["output"].update(applied=0),
                       lambda t: t["records"][10].pop("readback"),
                       lambda t: t["records"][10]["persisted"]["daemon"].pop("git"),
                       lambda t: t["records"][10]["readback"]["value"].update(version=2)):
            trace = deepcopy(self.node)
            mutate(trace)
            with self.assertRaises(m.MatrixError):
                config.check_trace(trace, "node", self.packages)

    def test_capture_rejects_unreviewed_diagnostics_and_unexpected_start_hints(self):
        case = next(c for c in config.cases() if c["variant"] == "literal")
        output = self.observed["set:literal"]["output"]
        for side, rc, stdout, stderr in (("node", 2, "", config.UNSUPPORTED), ("rust", 1, "", config.UNSUPPORTED),
                                        ("rust", 2, "", config.UNSUPPORTED + "extra"),
                                        ("node", 0, m._json_dump(output), ""),
                                        ("node", 0, m._json_dump({**output, "applied": True}), "")):
            with self.assertRaises(m.MatrixError):
                config.observe(case, side, Path("selected"), subprocess.CompletedProcess([], rc, stdout, stderr))

    def test_snapshot_rejects_decoy_default_home_pid_symlink_and_loose_mode(self):
        with tempfile.TemporaryDirectory(prefix="rp5l-config-boundary-") as tmp:
            root = Path(tmp)
            home, decoy = root / "selected", root / "decoy"
            home.mkdir()
            decoy.mkdir()
            self.assertIsNone(config.snapshot(home, decoy))
            path = home / "config.json"
            for other in (decoy / "config.json", root / ".paseo", home / "paseo.pid", path):
                other.write_text("{}")
                other.chmod(0o644)
                with self.assertRaises(m.MatrixError):
                    config.snapshot(home, decoy)
                other.unlink()
            path.symlink_to(home / "absent")
            with self.assertRaises(m.MatrixError):
                config.snapshot(home, decoy)
