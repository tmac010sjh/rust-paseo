"""Offline contract/failure tests; run with python3 -B -m unittest discover ... ."""
from contextlib import redirect_stdout
import copy
import io
import json
import os
from pathlib import Path
import socket
import stat
import sys
import threading
import time
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import cutover_verify as cutover


class SnapshotTests(unittest.TestCase):
    def setUp(self):
        self.sandbox = cutover.Sandbox()
        self.addCleanup(self.sandbox.__exit__)
        self.corpus = cutover.load_corpus()
        self.source = self.sandbox.materialize(self.corpus)

    def error(self, code):
        return self.assertRaisesRegex(cutover.VerificationError, "^" + code + "$")

    def test_readonly_copy_preserves_all_bytes_empty_dirs_and_unknown_fields(self):
        self.sandbox.seal(self.source)
        before = self.sandbox.inventory(self.source)
        target = self.sandbox.root / "load-home"
        self.sandbox.clone(self.source, target)
        after = self.sandbox.inventory(self.source)
        self.assertEqual(before, after)
        self.assertEqual(before.entries, self.sandbox.inventory(target).entries)
        self.assertEqual(before.summary()["files"], 10)
        self.assertEqual(before.summary()["directories"], 7)
        self.assertTrue((target / "creations/empty").is_dir())
        self.assertEqual((target / "extensions/opaque.bin").read_bytes(), b"\x00\x01\x02\xff")
        for relative, entry in before.entries.items():
            if entry["kind"] == "file":
                self.assertNotEqual((self.source / relative).stat().st_ino, (target / relative).stat().st_ino)
        agent = self.sandbox.read_json(target / "agents/synthetic-project/agent-active.json")
        self.assertTrue(agent["futureTopLevelField"]["bytesMustSurviveEvenIfNodeIgnoresIt"])
        self.assertEqual(agent["metadata"]["unknownFutureField"]["mustSurvive"], ["中文", None, 42])

    def test_metadata_projection_defaults_legacy_fields_and_archive(self):
        before = self.sandbox.inventory(self.source)
        projection = cutover.preview_home(self.sandbox, self.source)
        self.assertEqual(before, self.sandbox.inventory(self.source))
        self.assertEqual(len(projection["agents"]), 2)
        active, archived = projection["agents"]
        self.assertEqual(active["config"]["providerOptions"], {"legacyOption": True, "priority": "current"})
        self.assertNotIn("featureValues", active["config"])
        self.assertEqual(archived["lastStatus"], "closed")
        self.assertEqual(archived["labels"], {})
        self.assertIsNotNone(archived["archivedAt"])
        self.assertEqual(projection["config"]["daemon"]["hostnames"], ["localhost"])
        self.assertNotIn("allowedHosts", projection["config"]["daemon"])

    def test_inventory_detects_add_remove_and_single_byte_corruption(self):
        target = self.sandbox.root / "load-home"
        before = self.sandbox.clone(self.source, target)
        opaque = target / "extensions/opaque.bin"
        original = opaque.read_bytes()
        opaque.write_bytes(bytes([original[0] ^ 1]) + original[1:])
        self.assertNotEqual(before.entries, self.sandbox.inventory(target).entries)
        opaque.write_bytes(original)
        self.assertEqual(before.entries, self.sandbox.inventory(target).entries)
        opaque.unlink()
        self.assertNotEqual(before.entries, self.sandbox.inventory(target).entries)
        opaque.write_bytes(original)
        (target / "unexpected").write_bytes(b"fixture-only")
        self.assertNotEqual(before.entries, self.sandbox.inventory(target).entries)

    def test_source_change_during_copy_fails(self):
        original_write = self.sandbox.new_file
        mutated = False

        def mutate(path, data):
            nonlocal mutated
            original_write(path, data)
            if not mutated:
                mutated = True
                (self.source / "local-credential").write_bytes(b"changed-synthetic-value")

        with patch.object(self.sandbox, "new_file", side_effect=mutate), self.error("source_changed"):
            self.sandbox.clone(self.source, self.sandbox.root / "load-home")

    def test_soft_hard_directory_links_and_fifo_are_rejected(self):
        for variant in ("soft", "hard", "directory", "fifo"):
            with self.subTest(variant=variant):
                link = self.source / "unsafe-entry"
                if variant == "soft":
                    link.symlink_to(self.source / "server-id")
                elif variant == "hard":
                    os.link(self.source / "server-id", link)
                elif variant == "directory":
                    link.symlink_to(self.source / "agents", target_is_directory=True)
                else:
                    os.mkfifo(link)
                expected = ("symlink_forbidden" if variant in {"soft", "directory"}
                            else "hardlink_forbidden" if variant == "hard" else "special_file_forbidden")
                with self.error(expected):
                    self.sandbox.inventory(self.source)
                link.unlink()

    def test_directory_read_error_cannot_silently_skip_a_subtree(self):
        with patch.object(cutover.os, "scandir", side_effect=PermissionError("fixture-only")), self.error(
                "snapshot_walk_failed"):
            self.sandbox.inventory(self.source)

    def test_snapshot_source_must_belong_to_owned_sandbox(self):
        with self.error("outside_owned_sandbox"):
            self.sandbox.clone(Path("/does-not-exist-outside-sandbox"), self.sandbox.root / "load-home")
        # The path is rejected lexically without ever accessing a production home.
        with self.error("production_home_forbidden"):
            self.sandbox.path(self.sandbox.root / ".paseo")

    def test_directory_sync_accepts_owned_root_and_rejects_outside_or_linked_paths(self):
        state = self.sandbox.root / "synthetic-state.json"
        self.sandbox.atomic_json(state, {"synthetic": True})
        self.assertEqual(self.sandbox.read_json(state), {"synthetic": True})
        self.assertEqual(stat.S_IMODE(state.stat().st_mode), 0o600)
        before = cutover.metadata(state.stat())
        self.sandbox.sync_directory(self.sandbox.root)
        self.assertEqual(cutover.metadata(state.stat()), before)
        alias = self.sandbox.root / "linked-directory"
        alias.symlink_to(self.source, target_is_directory=True)
        for directory, code in ((self.sandbox.root.parent, "outside_owned_sandbox"),
                                (alias, "symlink_forbidden"),
                                (self.sandbox.root / ".paseo", "production_home_forbidden")):
            with self.subTest(code=code), patch.object(cutover.os, "fsync") as fsync, self.error(code):
                self.sandbox.sync_directory(directory)
            fsync.assert_not_called()

    def test_symlink_in_ancestor_and_root_is_rejected(self):
        alias = self.sandbox.root / "alias"
        alias.symlink_to(self.source, target_is_directory=True)
        with self.error("symlink_forbidden"):
            self.sandbox.inventory(alias)
        with self.error("symlink_forbidden"):
            self.sandbox.path(alias / "config.json")

    def test_no_overlapping_or_preexisting_copy_destination(self):
        for target in (self.source, self.source / "nested"):
            with self.subTest(target=target.name), self.error("overlapping_homes"):
                self.sandbox.clone(self.source, target)
        target = self.sandbox.root / "existing"
        target.mkdir()
        with self.assertRaises(FileExistsError):
            self.sandbox.clone(self.source, target)

    def test_fixture_path_escape_and_non_synthetic_input_rejected(self):
        for relative in ("../outside", "/absolute", "a/../../outside", "a//b", "a/./b",
                         ".", "", "a\\b", "a/.paseo/secret"):
            with self.subTest(relative=relative), self.error("unsafe_relative_path"):
                cutover.relative_path(relative)
        corpus = copy.deepcopy(self.corpus)
        corpus["synthetic"] = False
        with self.error("synthetic_corpus_required"):
            self.sandbox.materialize(corpus, "rejected-home")

    def test_corrupt_missing_duplicate_and_unlinked_metadata_fails(self):
        variants = {
            "invalid_json": ("agents/agent-archived.json", b"{corrupt"),
            "invalid_agent": ("agents/agent-archived.json", b"{}"),
            "duplicate_agent_id": ("agents/duplicate.json", cutover.canonical(
                self.corpus["files"]["agents/agent-archived.json"]["value"])),
            "dangling_project": ("projects/projects.json", b"[]"),
            "dangling_workspace": ("projects/workspaces.json", b"[]"),
        }
        for index, (code, (relative, data)) in enumerate(variants.items()):
            with self.subTest(code=code):
                target = self.sandbox.root / ("fault-" + str(index))
                self.sandbox.clone(self.source, target)
                (target / relative).write_bytes(data)
                with self.error(code):
                    cutover.preview_home(self.sandbox, target)
        (self.source / "server-id").unlink()
        with self.assertRaises(FileNotFoundError):
            cutover.preview_home(self.sandbox, self.source)

    def test_unsafe_network_or_startup_configuration_fails(self):
        for index, (field, value, code) in enumerate((
                ("daemon", {"listen": "127.0.0.1:6767", "relay": {"enabled": False}}, "unsafe_fixture_network_config"),
                ("daemon", {"listen": "127.0.0.1:0", "relay": {"enabled": True}}, "unsafe_fixture_network_config"),
                ("agents", {"resumeOnStartup": True}, "unsafe_fixture_execution_config"),
                ("pluginsEnabled", True, "unsafe_fixture_execution_config"))):
            with self.subTest(field=field, index=index):
                target = self.sandbox.root / ("unsafe-" + str(index))
                self.sandbox.clone(self.source, target)
                config = self.sandbox.read_json(target / "config.json")
                config[field] = value
                (target / "config.json").write_bytes(cutover.canonical(config))
                with self.error(code):
                    cutover.preview_home(self.sandbox, target)

    def test_duplicate_json_keys_non_finite_numbers_and_invalid_utf8_rejected(self):
        for data in (b'{"x":1,"x":2}', b'{"x":NaN}', b'{"x":Infinity}', b'{"x":1e999}', b'{"x":"\xff"}'):
            with self.subTest(data=data), self.assertRaises(cutover.VerificationError):
                cutover.parse_json(data)


class RoutingTests(unittest.TestCase):
    def setUp(self):
        self.sandbox = cutover.Sandbox()
        self.addCleanup(self.sandbox.__exit__)
        self.drill = cutover.RoutingDrill(self.sandbox)
        self.addCleanup(self.drill.close)

    def test_atomic_switch_rollback_and_retry_restore_exact_original(self):
        original_bytes = self.drill.route.read_bytes()
        self.drill.switch()
        self.assertEqual(self.sandbox.read_json(self.drill.route), self.drill.candidate)
        self.assertTrue(self.drill.journal.is_file())
        elapsed_ms = self.drill.rollback()
        self.assertLess(elapsed_ms, 10_000)
        self.assertEqual(self.drill.route.read_bytes(), original_bytes)
        self.drill.rollback()
        self.assertEqual(self.drill.route.read_bytes(), original_bytes)
        self.assertEqual(stat.S_IMODE(self.drill.route.stat().st_mode), 0o600)
        self.assertEqual(list(self.drill.directory.glob(".cutover-*")), [])
        for sock in self.drill.sockets:
            self.assertEqual(sock.getsockname()[0], "127.0.0.1")
            self.assertNotEqual(sock.getsockname()[1], 6767)

    def test_stale_switch_and_rollback_refuse_to_overwrite_unexpected_state(self):
        unexpected = dict(self.drill.original, generation=99)
        self.sandbox.atomic_json(self.drill.route, unexpected)
        with self.assertRaisesRegex(cutover.VerificationError, "^stale_route$"):
            self.drill.switch()
        self.assertEqual(self.sandbox.read_json(self.drill.route), unexpected)
        self.sandbox.atomic_json(self.drill.route, self.drill.original)
        self.drill.switch()
        self.sandbox.atomic_json(self.drill.route, unexpected)
        with self.assertRaisesRegex(cutover.VerificationError, "^stale_route$"):
            self.drill.rollback()
        self.assertEqual(self.sandbox.read_json(self.drill.route), unexpected)

    def test_failed_route_replace_keeps_original_and_durable_rollback_plan(self):
        real_replace = os.replace

        def fail_active(source, destination):
            if destination == self.drill.route:
                self.assertTrue(self.drill.journal.is_file())
                raise OSError("synthetic-secret-must-not-be-reported")
            return real_replace(source, destination)

        with patch.object(cutover.os, "replace", side_effect=fail_active), self.assertRaises(OSError):
            self.drill.switch()
        self.assertEqual(self.sandbox.read_json(self.drill.route), self.drill.original)
        self.assertEqual(list(self.drill.directory.glob(".cutover-*")), [])
        self.drill.rollback()
        self.assertEqual(self.sandbox.read_json(self.drill.route), self.drill.original)

    def test_failure_after_active_commit_can_use_durable_plan_to_rollback(self):
        real_atomic_json = self.sandbox.atomic_json

        def fail_after_commit(path, value):
            real_atomic_json(path, value)
            if path == self.drill.route:
                raise OSError("simulated-directory-fsync-failure-after-rename")

        with patch.object(self.sandbox, "atomic_json", side_effect=fail_after_commit), self.assertRaises(OSError):
            self.drill.switch()
        self.assertEqual(self.sandbox.read_json(self.drill.route), self.drill.candidate)
        self.assertTrue(self.drill.journal.is_file())
        self.drill.rollback()
        self.assertEqual(self.sandbox.read_json(self.drill.route), self.drill.original)

    def test_failed_rollback_directory_sync_is_not_hidden_by_idempotent_retry(self):
        self.drill.switch()
        real_fsync = cutover.os.fsync
        directory_syncs = 0

        def fail_directory_sync(fd):
            nonlocal directory_syncs
            if stat.S_ISDIR(os.fstat(fd).st_mode):
                directory_syncs += 1
                raise OSError("simulated-persistent-directory-fsync-failure")
            return real_fsync(fd)

        with patch.object(cutover.os, "fsync", side_effect=fail_directory_sync):
            with self.assertRaises(OSError):
                self.drill.rollback()
            self.assertEqual(self.sandbox.read_json(self.drill.route), self.drill.original)
            before_retry = self.sandbox.inventory(self.drill.directory)
            # The rename already happened, but its failed fsync must still be retried.
            with self.assertRaises(OSError):
                self.drill.rollback()
        self.assertEqual(directory_syncs, 2)
        self.assertEqual(before_retry, self.sandbox.inventory(self.drill.directory))
        with patch.object(cutover.os, "fsync", wraps=real_fsync) as fsync:
            self.drill.rollback()
        fsync.assert_called_once()
        self.assertEqual(before_retry, self.sandbox.inventory(self.drill.directory))

    def test_each_switch_fsync_failure_preserves_recoverable_old_or_new_state(self):
        for failed_call in range(1, 5):
            with self.subTest(failed_call=failed_call), cutover.Sandbox() as sandbox, cutover.RoutingDrill(sandbox) as drill:
                real_fsync = cutover.os.fsync
                synced = []

                def fail_at_phase(fd):
                    synced.append("directory" if stat.S_ISDIR(os.fstat(fd).st_mode) else "file")
                    if len(synced) == failed_call:
                        raise OSError("simulated-fsync-failure")
                    return real_fsync(fd)

                with patch.object(cutover.os, "fsync", side_effect=fail_at_phase), self.assertRaises(OSError):
                    drill.switch()
                self.assertEqual(synced, ["file", "directory", "file", "directory"][:failed_call])
                expected = drill.candidate if failed_call == 4 else drill.original
                self.assertEqual(sandbox.read_json(drill.route), expected)
                self.assertEqual(list(drill.directory.glob(".cutover-*")), [])
                if failed_call == 1:
                    self.assertFalse(drill.journal.exists())
                    drill.switch()
                else:
                    self.assertEqual(sandbox.read_json(drill.journal), drill.rollback_plan())
                drill.rollback()
                self.assertEqual(sandbox.read_json(drill.route), drill.original)
                drill.rollback()

    def test_journal_write_failure_prevents_switch(self):
        with patch.object(cutover.os, "replace", side_effect=OSError("fixture-failure")), self.assertRaises(OSError):
            self.drill.switch()
        self.assertEqual(self.sandbox.read_json(self.drill.route), self.drill.original)
        self.assertFalse(self.drill.journal.exists())

    def test_corrupted_rollback_plan_fails_without_active_route_change(self):
        self.drill.switch()
        plan = self.sandbox.read_json(self.drill.journal)
        plan["original"]["endpoint"] = "127.0.0.1:6767"
        self.sandbox.atomic_json(self.drill.journal, plan)
        with self.assertRaisesRegex(cutover.VerificationError, "^invalid_rollback_plan$"):
            self.drill.rollback()
        self.assertEqual(self.sandbox.read_json(self.drill.route), self.drill.candidate)

    def test_numeric_aliases_cannot_bypass_switch_precondition(self):
        for field, value in (("generation", False), ("generation", 0.0),
                             ("schema_version", True), ("schema_version", 1.0)):
            with self.subTest(field=field, value=value):
                altered = dict(self.drill.original, **{field: value})
                self.sandbox.atomic_json(self.drill.route, altered)
                before = self.sandbox.inventory(self.drill.directory)
                with self.assertRaisesRegex(cutover.VerificationError, "^stale_route$"):
                    self.drill.switch()
                self.assertEqual(before, self.sandbox.inventory(self.drill.directory))
        self.sandbox.atomic_json(self.drill.route, self.drill.original)
        self.drill.switch()
        self.drill.rollback()

    def test_numeric_aliases_cannot_bypass_rollback_precondition(self):
        self.drill.switch()
        for route in (self.drill.original, self.drill.candidate):
            for field in ("generation", "schema_version"):
                for value in (bool(route[field]), float(route[field])):
                    with self.subTest(active=route["active"], field=field, value=value):
                        self.sandbox.atomic_json(self.drill.route, dict(route, **{field: value}))
                        before = self.sandbox.inventory(self.drill.directory)
                        with self.assertRaisesRegex(cutover.VerificationError, "^stale_route$"):
                            self.drill.rollback()
                        self.assertEqual(before, self.sandbox.inventory(self.drill.directory))
        self.sandbox.atomic_json(self.drill.route, self.drill.candidate)
        self.drill.rollback()

    def test_rollback_plan_requires_exact_structure_types_and_digests(self):
        self.drill.switch()
        plan = self.sandbox.read_json(self.drill.journal)
        invalid = [[], None, True, {**plan, "unexpected": "synthetic-only"}]
        for field in plan:
            missing = copy.deepcopy(plan)
            del missing[field]
            invalid.append(missing)
        for value in (True, 1.0):
            invalid.append({**plan, "schema_version": value})
        for target in ("original", "candidate"):
            for field in ("generation", "schema_version"):
                for conversion in (bool, float):
                    altered = copy.deepcopy(plan)
                    altered[target][field] = conversion(altered[target][field])
                    # A matching altered digest still cannot authorize a different state.
                    invalid.append(altered)
                    rehashed = copy.deepcopy(altered)
                    rehashed[target + "_sha256"] = cutover.digest(rehashed[target])
                    invalid.append(rehashed)
            invalid.append({**plan, target + "_sha256": "0" * 64})
        for index, altered in enumerate(invalid):
            with self.subTest(case=index):
                self.sandbox.atomic_json(self.drill.journal, altered)
                before = self.sandbox.inventory(self.drill.directory)
                with self.assertRaisesRegex(cutover.VerificationError, "^invalid_rollback_plan$"):
                    self.drill.rollback()
                self.assertEqual(before, self.sandbox.inventory(self.drill.directory))
        # Formatting and key order are not state changes, so this remains recoverable.
        self.drill.journal.write_text(json.dumps(dict(reversed(list(plan.items()))), indent=2))
        self.drill.rollback()
        self.drill.rollback()

    def test_write_readback_uses_same_exact_state_rules(self):
        read = self.sandbox.read_json
        for operation, target, code in (("switch", self.drill.candidate, "switch_not_applied"),
                                        ("rollback", self.drill.original, "rollback_not_restored")):
            with self.subTest(operation=operation):
                if operation == "rollback":
                    self.drill.switch()
                route_reads = 0

                def alias_after_write(path):
                    nonlocal route_reads
                    actual = read(path)
                    if path == self.drill.route:
                        route_reads += 1
                        if route_reads == 2:
                            return dict(actual, generation=float(actual["generation"]))
                    return actual

                with patch.object(self.sandbox, "read_json", side_effect=alias_after_write), self.assertRaisesRegex(
                        cutover.VerificationError, "^" + code + "$"):
                    getattr(self.drill, operation)()
                self.assertEqual(read(self.drill.route), target)
                self.drill.rollback()

    def test_competing_switches_are_serialized_and_stale_one_fails(self):
        barrier = threading.Barrier(2)
        outcomes = []

        def switch():
            barrier.wait(timeout=2)
            try:
                self.drill.switch()
                outcomes.append("switched")
            except cutover.VerificationError as exc:
                outcomes.append(str(exc))

        threads = [threading.Thread(target=switch) for _ in range(2)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=5)
            self.assertFalse(thread.is_alive())
        self.assertCountEqual(outcomes, ["switched", "stale_route"])
        self.drill.rollback()

    def test_busy_lock_fails_within_rollback_budget(self):
        self.drill.switch()
        started = time.monotonic()
        with self.drill.locked(), self.assertRaisesRegex(cutover.VerificationError, "^routing_busy$"):
            self.drill.rollback()
        self.assertLess(time.monotonic() - started, 3)
        self.drill.rollback()

    def test_rollback_budget_overrun_is_reported(self):
        self.drill.switch()
        with patch.object(cutover.time, "monotonic", side_effect=[0, 0, 11]), self.assertRaisesRegex(
                cutover.VerificationError, "^rollback_budget_exceeded$"):
            self.drill.rollback()
        self.assertEqual(self.sandbox.read_json(self.drill.route), self.drill.original)

    def test_atomic_writer_leaves_complete_old_or_new_json_for_concurrent_reader(self):
        # Hold an old inode through rename: snapshot stat checks intentionally reject
        # this change, but an atomic route reader can still parse the complete file.
        with self.drill.route.open("rb") as original:
            self.drill.switch()
            self.assertEqual(os.fstat(original.fileno()).st_nlink, 0)
            self.assertEqual(cutover.parse_json(original.read()), self.drill.original)
            self.assertEqual(cutover.parse_json(self.drill.route.read_bytes()), self.drill.candidate)
        self.drill.rollback()
        errors, observed = [], set()
        done, first_read = threading.Event(), threading.Event()

        def reader():
            while not done.is_set():
                try:
                    route = cutover.parse_json(self.drill.route.read_bytes())
                    self.assertIn(route, (self.drill.original, self.drill.candidate))
                    observed.add(route["active"])
                    first_read.set()
                except BaseException as exc:
                    errors.append(type(exc).__name__)
                    return

        thread = threading.Thread(target=reader)
        thread.start()
        try:
            self.assertTrue(first_read.wait(timeout=3))
            self.drill.switch()
            self.drill.rollback()
        finally:
            done.set()
            thread.join(timeout=3)
        self.assertFalse(thread.is_alive())
        self.assertFalse(errors)
        self.assertTrue(observed)


class CliTests(unittest.TestCase):
    def invoke(self, args):
        output = io.StringIO()
        with redirect_stdout(output):
            code = cutover.main(args)
        return code, json.loads(output.getvalue()), output.getvalue()

    def test_dry_run_requires_no_external_service_and_keeps_pending_gates(self):
        with patch.object(socket.socket, "connect", side_effect=AssertionError("no network allowed")):
            code, report, serialized = self.invoke(["--dry-run"])
        self.assertEqual(code, 0)
        self.assertEqual(report["scope"], "offline_rehearsal")
        self.assertFalse(report["ready_for_production"])
        self.assertEqual(len(report["pending_gates"]), 5)
        self.assertEqual(set(report["checks"].values()), {"passed"})
        corpus = cutover.load_corpus()
        self.assertNotIn(corpus["files"]["local-credential"]["value"].strip(), serialized)
        self.assertNotIn(corpus["files"]["daemon-keypair.json"]["value"]["secretKeyB64"], serialized)
        self.assertNotIn("secretKeyB64", serialized)
        self.assertNotIn("/tmp/", serialized)

    def test_argument_errors_are_structured_without_echoing_inputs(self):
        for args in ([], ["--execute-production", "synthetic-secret"], ["--dry-run", "--home", "/never/.paseo"]):
            with self.subTest(args=args):
                code, report, serialized = self.invoke(args)
                self.assertEqual(code, 2)
                self.assertEqual(report["error_code"], "invalid_arguments")
                self.assertNotIn("synthetic-secret", serialized)
                self.assertNotIn("/never/", serialized)

    def test_io_failure_diagnostics_never_expose_exception_text(self):
        with patch.object(cutover, "run_rehearsal", side_effect=OSError("synthetic-secret-payload")):
            code, report, serialized = self.invoke(["--dry-run"])
        self.assertEqual(code, 2)
        self.assertEqual(report["error_code"], "io_or_fixture_error")
        self.assertNotIn("synthetic-secret-payload", serialized)

    def test_report_is_new_private_json_and_cannot_overwrite_or_follow_link(self):
        with cutover.Sandbox() as sandbox:
            report_file = sandbox.root / "evidence.json"
            code, report, _ = self.invoke(["--dry-run", "--report", str(report_file)])
            self.assertEqual(code, 0)
            self.assertEqual(json.loads(report_file.read_text()), report)
            self.assertEqual(stat.S_IMODE(report_file.stat().st_mode), 0o600)
            original = report_file.read_bytes()
            code, failed, _ = self.invoke(["--dry-run", "--report", str(report_file)])
            self.assertEqual(code, 2)
            self.assertEqual(failed["error_code"], "io_or_fixture_error")
            self.assertEqual(report_file.read_bytes(), original)
            alias = sandbox.root / "link.json"
            alias.symlink_to(report_file)
            code, failed, _ = self.invoke(["--dry-run", "--report", str(alias)])
            self.assertEqual(code, 2)
            self.assertEqual(failed["error_code"], "symlink_forbidden")
            self.assertEqual(report_file.read_bytes(), original)


if __name__ == "__main__":
    unittest.main()
