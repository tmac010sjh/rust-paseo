"""Offline W4.3 Rust probe contracts; the live example runs via cutover_storage.py."""
from contextlib import redirect_stdout
import copy
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import cutover_storage as storage
from cutover_verify import Sandbox, VerificationError, canonical, digest, load_corpus, preview_home


class WritebackTests(unittest.TestCase):
    def setUp(self):
        self.sandbox = Sandbox()
        self.addCleanup(self.sandbox.__exit__)
        corpus = load_corpus()
        self.source = self.sandbox.materialize(corpus)
        self.home = self.sandbox.root / "load-home"
        self.sandbox.clone(self.source, self.home)
        self.mapping = corpus["rust_writeback_paths"]
        for old, new in self.mapping.items():
            value = storage.normalized_agent(self.sandbox.read_json(self.home / old))
            (self.home / old).unlink()
            self.sandbox.new_file(self.home / new, canonical(value) + b"\n")

    def verify(self):
        return storage.verify_writeback(self.sandbox, self.source, self.home, self.mapping)

    def error(self, code):
        return self.assertRaisesRegex(VerificationError, "^" + code + "$")

    def test_exact_defaults_paths_and_json_reformat_are_allowed(self):
        config = self.sandbox.read_json(self.home / "config.json")
        (self.home / "config.json").write_text(json.dumps(config, indent=4, ensure_ascii=False) + "\n")
        report = self.verify()
        self.assertTrue(report["exact_allowlist_matched"])
        self.assertTrue(report["full_record_and_unknown_fields_preserved"])
        self.assertEqual(report["agent_relocations"], 2)
        self.assertEqual(storage.raw_state(self.sandbox, self.source), storage.raw_state(self.sandbox, self.home))

    def test_unknown_agent_field_loss_fails_even_if_node_projection_is_identical(self):
        before = preview_home(self.sandbox, self.home)
        path = self.home / self.mapping["agents/synthetic-project/agent-active.json"]
        value = self.sandbox.read_json(path)
        value.pop("futureTopLevelField")
        path.write_bytes(canonical(value))
        self.assertEqual(before, preview_home(self.sandbox, self.home))
        with self.error("agent_writeback_field_loss"):
            self.verify()
        self.assertNotEqual(digest(storage.raw_state(self.sandbox, self.source)),
                            digest(storage.raw_state(self.sandbox, self.home)))

    def test_extra_file_empty_directory_and_unremoved_legacy_record_are_rejected(self):
        for relative in ("extensions/unexpected.tmp", "agents/agent-archived.json", "unapproved-empty"):
            with self.subTest(relative=relative):
                path = self.home / relative
                if relative == "unapproved-empty":
                    path.mkdir()
                else:
                    path.write_bytes(b"synthetic-only")
                with self.error("unexpected_writeback_paths"):
                    self.verify()
                if path.is_dir():
                    path.rmdir()
                else:
                    path.unlink()

    def test_retained_empty_directory_cannot_disappear(self):
        (self.home / "creations/empty").rmdir()
        with self.error("unexpected_writeback_paths"):
            self.verify()

    def test_identity_timeline_and_opaque_content_must_be_byte_exact(self):
        for relative in ("local-credential", "server-id", "agent-timelines/agent-active.jsonl", "extensions/opaque.bin"):
            with self.subTest(relative=relative):
                path = self.home / relative
                original = path.read_bytes()
                path.write_bytes(original + b"x")
                with self.error("unapproved_writeback_change"):
                    self.verify()
                path.write_bytes(original)

    def test_config_keypair_and_registry_semantic_changes_are_rejected(self):
        for relative in ("config.json", "daemon-keypair.json", "projects/projects.json", "projects/workspaces.json"):
            with self.subTest(relative=relative):
                path = self.home / relative
                original = path.read_bytes()
                value = self.sandbox.read_json(path)
                target = value[0] if isinstance(value, list) else value
                target["unapprovedExtension"] = True
                path.write_bytes(canonical(value))
                with self.error("json_writeback_field_loss"):
                    self.verify()
                path.write_bytes(original)

    def test_boolean_to_number_is_not_accepted_as_semantic_equality(self):
        path = self.home / "config.json"
        value = self.sandbox.read_json(path)
        value["pluginsEnabled"] = 0  # Python False == 0; JSON values differ.
        path.write_bytes(canonical(value))
        with self.error("json_writeback_field_loss"):
            self.verify()

    def test_missing_duplicate_and_escaping_relocation_mapping_are_rejected(self):
        original = self.mapping
        for mapping in ({}, {name: "agents/duplicate.json" for name in original},
                        {**original, "agents/agent-archived.json": "agents/../escape.json"}):
            self.mapping = mapping
            with self.subTest(mapping=mapping), self.assertRaises(VerificationError):
                self.verify()
        self.mapping = original


class ProbeContractTests(unittest.TestCase):
    def setUp(self):
        self.sandbox = Sandbox()
        self.addCleanup(self.sandbox.__exit__)
        self.home = self.sandbox.materialize(load_corpus(), "load-home")
        self.expected = storage.raw_state(self.sandbox, self.home)

    def report(self, state=None):
        state = self.expected if state is None else state
        return {"schema_version": 1, "status": "passed", "scope": "isolated_rust_storage_probe", "mode": "read-only",
                "counts": {kind: len(state[kind]) for kind in ("agents", "projects", "workspaces")},
                "before_sha256": digest(state), "reopened_sha256": digest(state),
                "load_issues": 0, "identity_roundtrip_unchanged": True}

    def test_same_count_id_association_and_unknown_field_changes_fail_full_record_check(self):
        storage.verify_probe_state(self.report(), self.expected)
        for kind in ("id", "association", "extension", "config"):
            with self.subTest(kind=kind):
                state = copy.deepcopy(self.expected)
                active = next(row for row in state["agents"] if row["id"] == "agent-active")
                if kind == "id":
                    active["id"] = "same-count-replacement"
                elif kind == "association":
                    active["workspaceId"] = None
                elif kind == "extension":
                    active.pop("futureTopLevelField")
                else:
                    state["config"]["daemon"]["relay"]["enabled"] = True
                report = self.report(state)
                self.assertEqual(report["counts"], self.report()["counts"])
                with self.assertRaisesRegex(VerificationError, "^rust_storage_full_record_mismatch$"):
                    storage.verify_probe_state(report, self.expected)

    def test_load_issue_identity_failure_record_loss_and_reopen_drift_fail(self):
        for field, value in (("load_issues", 1), ("identity_roundtrip_unchanged", False),
                             ("counts", {"agents": 1, "projects": 1, "workspaces": 1}),
                             ("reopened_sha256", "0" * 64)):
            with self.subTest(field=field), self.assertRaises(VerificationError):
                storage.verify_probe_state(dict(self.report(), **{field: value}), self.expected)

    def test_probe_subprocess_environment_has_no_inherited_credentials_and_is_bounded(self):
        result = subprocess.CompletedProcess([], 0, canonical(self.report()), b"not-forwarded")
        with patch.dict(os.environ, {"SYNTHETIC_TEST_SECRET": "do-not-inherit", "LD_PRELOAD": "do-not-inherit"}), \
                patch.object(storage.subprocess, "run", return_value=result) as run:
            actual = storage.invoke_probe(self.sandbox, self.home, Path("/synthetic/cutover_probe"), "read-only")
        self.assertEqual(actual, self.report())
        self.assertEqual(run.call_args.kwargs["timeout"], 20)
        self.assertNotIn("SYNTHETIC_TEST_SECRET", run.call_args.kwargs["env"])
        self.assertNotIn("LD_PRELOAD", run.call_args.kwargs["env"])
        self.assertEqual(run.call_args.kwargs["env"]["PASEO_HOME"], str(self.home))

    def test_timeout_and_unexpected_exit_or_report_cannot_pass(self):
        with patch.object(storage.subprocess, "run", side_effect=subprocess.TimeoutExpired("synthetic-secret", 20)), \
                self.assertRaisesRegex(VerificationError, "^rust_probe_timeout$"):
            storage.invoke_probe(self.sandbox, self.home, Path("/synthetic/cutover_probe"), "read-only")
        variants = [(7, self.report()), (0, dict(self.report(), mode="writeback")),
                    (0, dict(self.report(), scope="other")), (0, []),
                    (0, {"schema_version": 1, "status": "failed", "error_code": "rust_storage_probe_failed"})]
        for code, report in variants:
            with self.subTest(code=code, report=report):
                result = subprocess.CompletedProcess([], code, canonical(report), b"synthetic-secret")
                with patch.object(storage.subprocess, "run", return_value=result), self.assertRaises(VerificationError):
                    storage.invoke_probe(self.sandbox, self.home, Path("/synthetic/cutover_probe"), "read-only")

    def test_only_dedicated_disk_target_debug_and_release_probes_are_allowed(self):
        root = Path("/home/ubuntu/ws/project/rust-paseo/target/wt-rp-4c-cutover-readiness-pack")
        for profile in ("debug", "release"):
            probe = root / profile / "examples/cutover_probe"
            with self.subTest(profile=profile), patch.object(Path, "is_file", return_value=True), \
                    patch.object(storage.os, "access", return_value=True):
                self.assertEqual(storage.checked_probe(probe), probe)

    def test_legacy_shm_and_other_target_paths_are_rejected_before_executable_checks(self):
        paths = [
            Path("/dev/shm/rust-paseo-wt-rp-4c-cutover-readiness-pack") / profile / "examples/cutover_probe"
            for profile in ("debug", "release")
        ]
        paths += [
            Path("/home/ubuntu/ws/project/rust-paseo/target/debug/examples/cutover_probe"),
            Path("/home/ubuntu/ws/project/rust-paseo/target/wt-other/debug/examples/cutover_probe"),
            Path("/home/ubuntu/ws/project/rust-paseo/target/wt-rp-4c-cutover-readiness-pack/debug/cutover_probe"),
        ]
        for probe in paths:
            with self.subTest(probe=probe), patch.object(Path, "is_file", return_value=True) as is_file, \
                    patch.object(storage.os, "access", return_value=True) as access, \
                    self.assertRaisesRegex(VerificationError, "^rust_probe_path_forbidden$"):
                storage.checked_probe(probe)
            is_file.assert_not_called()
            access.assert_not_called()

    def test_outside_target_probe_and_bad_arguments_fail_without_execution_or_echo(self):
        for args in ([], ["--probe", "/untrusted/synthetic-secret"],
                     ["--probe", "/dev/shm/rust-paseo-wt-rp-4c-cutover-readiness-pack/debug/examples/cutover_probe"],
                     ["--probe", "/untrusted/synthetic-secret", "--home", "/never/.paseo"]):
            output = io.StringIO()
            with self.subTest(args=args), patch.object(storage.subprocess, "run") as run, redirect_stdout(output):
                code = storage.main(args)
            self.assertEqual(code, 2)
            run.assert_not_called()
            report = json.loads(output.getvalue())
            self.assertEqual(report["status"], "failed")
            self.assertFalse(report["ready_for_production"])
            self.assertNotIn("synthetic-secret", output.getvalue())
            self.assertNotIn("/never/", output.getvalue())


if __name__ == "__main__":
    unittest.main()
