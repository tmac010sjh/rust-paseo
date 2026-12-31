"""Exercise integration decisions and gate failures without starting services."""

import contextlib
import hashlib
import importlib.util
import io
import json
from pathlib import Path
import subprocess
import tempfile
import tomllib
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location(
    "integration_gate", Path(__file__).resolve().parents[1] / "integration_gate.py"
)
gate = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gate)


def project(name, dependencies=()):
    return {"id": name, "depends_on": list(dependencies)}


def done(name, **changes):
    return dict({"id": name, "status": "done", "last_verify_status": "✅ 通过（01:02:03）",
                 "branch": f"pi-dev/{name}", "blocked": False}, **changes)


class PlanTests(unittest.TestCase):
    def plan(self, projects, statuses, integrated=(), missing=()):
        return gate.integration_plan(
            {"subprojects": projects}, {"subprojects": statuses},
            lambda branch: None if branch.removeprefix("pi-dev/") in missing else branch + "-sha",
            lambda sha: sha.removeprefix("pi-dev/").removesuffix("-sha") in integrated,
        )

    def test_reversed_config_is_ordered_and_shared_dependency_is_merged_once(self):
        projects = [project("leaf", ["left", "right"]), project("right", ["base"]),
                    project("left", ["base"]), project("base")]
        result = self.plan(projects, [done(p["id"]) for p in projects])
        self.assertEqual([p["id"] for p in result["ready"]], ["base", "left", "right", "leaf"])
        self.assertEqual(result["ready"][0]["sha"], "pi-dev/base-sha")

    def test_self_reported_done_cannot_bypass_supervisor_verification(self):
        result = self.plan([project("source"), project("leaf", ["source"])],
                           [done("source", last_verify_status="❌ 未通过", done=True), done("leaf")])
        self.assertEqual(result["ready"], [])
        self.assertEqual(result["waiting"][1]["unmet"], ["source"])

    def test_running_blocked_missing_and_unverified_sources_are_excluded(self):
        changes = [{"status": "running"}, {"blocked": True}, {"last_verify_status": "未运行"},
                   {"last_verify_status": "❌ 未通过（之前 ✅ 通过）"}]
        for change in changes:
            with self.subTest(change=change):
                self.assertEqual(self.plan([project("a")], [done("a", **change)])["ready"], [])
        self.assertEqual(self.plan([project("a")], [done("a")], missing=["a"])["ready"], [])
        self.assertEqual(self.plan([project("a")], [])["ready"], [])

    def test_ancestor_is_not_remerged_but_satisfies_dependencies(self):
        result = self.plan([project("b", ["a"]), project("a")], [done("a"), done("b")], ["a"])
        self.assertEqual([p["id"] for p in result["ready"]], ["b"])
        self.assertEqual([p["id"] for p in result["already_integrated"]], ["a"])

    def test_integrated_middle_cannot_bypass_a_waiting_prerequisite(self):
        projects = [project("leaf", ["middle"]), project("middle", ["base"]), project("base")]
        for base, missing in [(done("base", last_verify_status="❌ 未通过"), []),
                              (done("base", blocked=True), []), (done("base"), ["base"])]:
            with self.subTest(base=base, missing=missing):
                result = self.plan(projects, [base, done("middle"), done("leaf")],
                                   integrated=["middle"], missing=missing)
                self.assertEqual(result["ready"], [])
                self.assertEqual(result["already_integrated"], [])
                self.assertEqual(result["waiting"][1:], [
                    {"id": "middle", "reason": "dependencies not ready", "unmet": ["base"]},
                    {"id": "leaf", "reason": "dependencies not ready", "unmet": ["middle"]},
                ])

    def test_recovered_prerequisite_precedes_leaf_without_remerging_middle(self):
        projects = [project("leaf", ["middle"]), project("middle", ["base"]), project("base")]
        result = self.plan(projects, [done(p["id"]) for p in projects], integrated=["middle"])
        self.assertEqual([p["id"] for p in result["ready"]], ["base", "leaf"])
        self.assertEqual([p["id"] for p in result["already_integrated"]], ["middle"])
        self.assertEqual(result["waiting"], [])

    def test_unverified_ancestor_is_reported_without_unlocking_dependants(self):
        projects = [project("leaf", ["source"]), project("source")]
        for changes, reason in [
            ({"last_verify_status": "未运行"}, "independent supervisor verification has not passed"),
            ({"last_verify_status": "❌ 未通过"}, "independent supervisor verification has not passed"),
            ({"status": "running"}, "not done"),
            ({"blocked": True}, "supervisor reports blocked"),
        ]:
            with self.subTest(changes=changes):
                source = done("source", **changes)
                result = self.plan(projects, [source, done("leaf")], integrated=["source"])
                self.assertEqual(result["ready"], [])
                self.assertEqual(result["already_integrated"], [])
                self.assertEqual(result["waiting"], [
                    {"id": "source", "reason": reason},
                    {"id": "leaf", "reason": "dependencies not ready", "unmet": ["source"]},
                ])
                self.assertEqual(result["unverified_in_head"], [{
                    "id": "source", "branch": "pi-dev/source", "sha": "pi-dev/source-sha",
                    "reason": reason, "status": source["status"],
                    "verification": source["last_verify_status"],
                }])

    def test_unverified_branches_outside_head_are_only_waiting(self):
        statuses = [done("source", last_verify_status="未运行")]
        for missing in [[], ["source"]]:
            with self.subTest(missing=missing):
                result = self.plan([project("source")], statuses, missing=missing)
                self.assertEqual(result["ready"], [])
                self.assertEqual(result["unverified_in_head"], [])
                self.assertEqual(len(result["waiting"]), 1)

    def test_verified_ancestor_clears_warning_and_unlocks_dependants(self):
        result = self.plan([project("leaf", ["source"]), project("source")],
                           [done("source"), done("leaf")], integrated=["source"])
        self.assertEqual(result["unverified_in_head"], [])
        self.assertEqual([p["id"] for p in result["already_integrated"]], ["source"])
        self.assertEqual([p["id"] for p in result["ready"]], ["leaf"])

    def test_invalid_graphs_and_stale_state_fail_closed(self):
        examples = [
            ([project("a", ["absent"])], []),
            ([project("a", ["b"]), project("b", ["a"])], []),
            ([project("a"), project("a")], []),
            ([project("a")], [done("a"), done("a")]),
            ([project("a")], [done("unexpected")]),
            ([project("a")], [done("a", depends_on=["b"])]),
            ([project("a")], [done("a", branch="main")]),
        ]
        for projects, statuses in examples:
            with self.subTest(projects=projects, statuses=statuses):
                with self.assertRaises(gate.IntegrationError):
                    self.plan(projects, statuses)

    def test_explicit_non_source_tasks_are_reported_without_resolving_a_branch(self):
        projects = [dict(project("guardian"), worktree=False), project("source")]
        statuses = [done("guardian", branch=""), done("source")]
        with patch.object(gate, "resolve", return_value="source-sha") as resolve:
            result = gate.integration_plan({"subprojects": projects}, {"subprojects": statuses},
                                           resolve, lambda _: False)
        self.assertEqual(result["non_sources"], ["guardian"])
        self.assertEqual([p["id"] for p in result["ready"]], ["source"])
        resolve.assert_called_once_with("pi-dev/source")
        # A branchless entry in state cannot authorize bypassing versioned config.
        with self.assertRaisesRegex(gate.IntegrationError, "absent from config: guardian"):
            self.plan([project("source")], statuses)
        with self.assertRaisesRegex(gate.IntegrationError, "depends on non-source task"):
            self.plan([projects[0], project("source", ["guardian"])], statuses)

    def test_integrator_is_never_a_source(self):
        result = self.plan([project(gate.INTEGRATOR)], [done(gate.INTEGRATOR)])
        self.assertEqual(result["ready"], [])


WORKSPACE = ["--locked", "--workspace", "--config", "scripts/integration-cargo.toml"]


class MainlineTests(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(patch.object(gate, "ROOT", root))
        self.enterContext(patch.dict(gate.os.environ, HOME=str(root),
                                     GIT_AUTHOR_NAME="test", GIT_AUTHOR_EMAIL="test@example.invalid",
                                     GIT_COMMITTER_NAME="test", GIT_COMMITTER_EMAIL="test@example.invalid"))
        gate.git("init", "-q", "--template=", "-b", f"pi-dev/{gate.INTEGRATOR}")
        gate.git("commit", "--allow-empty", "-qm", "base")
        self.main = "refs/remotes/origin/main"

    def plan_inputs(self):
        # Keep HEAD fixed while creating a distinct source with the same tree.
        source = gate.git("commit-tree", "HEAD^{tree}", "-p", "HEAD", "-m", "source").stdout.strip()
        gate.git("update-ref", "refs/heads/pi-dev/source", source)
        config = gate.ROOT / "config.json"
        state = gate.ROOT / "state.json"
        config.write_text(json.dumps({"subprojects": [project("source")]}))
        state.write_text(json.dumps({"subprojects": [done("source")]}))
        argv = ["integration_gate.py", "plan", "--config", str(config), "--state", str(state)]
        self.enterContext(patch.object(gate.sys, "argv", argv))
        return config, state

    def test_cli_uses_explicit_snapshot_and_records_exact_input_hashes(self):
        config, state = self.plan_inputs()
        with contextlib.redirect_stdout(io.StringIO()) as output:
            self.assertEqual(gate.main(), 0)
        result = json.loads(output.getvalue())
        self.assertEqual(result["head"], gate.git("rev-parse", "HEAD").stdout.strip())
        self.assertIsNone(result["origin_main"])
        self.assertEqual(result["ready"][0]["sha"], gate.resolve("pi-dev/source"))
        self.assertEqual(result["config_sha256"], hashlib.sha256(config.read_bytes()).hexdigest())
        self.assertEqual(result["state_sha256"], hashlib.sha256(state.read_bytes()).hexdigest())

    def test_same_tree_source_stays_ready_until_merge_commit(self):
        self.plan_inputs()
        gate.git("update-ref", self.main, "HEAD")
        base = gate.candidate()
        source = gate.resolve("pi-dev/source")

        def plan():
            with contextlib.redirect_stdout(io.StringIO()) as output:
                self.assertEqual(gate.main(), 0)
            return json.loads(output.getvalue())

        gate.git("merge", "--no-ff", "--no-commit", source)
        self.assertEqual(gate.candidate(), dict(base, parents=[base["parents"][0], source]))
        pending = plan()
        self.assertEqual([row["sha"] for row in pending["ready"]], [source])
        self.assertEqual(pending["already_integrated"], [])

        gate.git("commit", "-qm", "merge source")
        self.assertEqual(gate.candidate()["tree"], base["tree"])
        merged = plan()
        self.assertNotEqual(merged["head"], base["origin_main"])
        self.assertEqual(merged["origin_main"], base["origin_main"])
        self.assertEqual(merged["ready"], [])
        self.assertEqual(merged["already_integrated"], pending["ready"])

    def test_plan_rejects_head_change_even_with_identical_tree(self):
        self.plan_inputs()
        original = gate.is_ancestor

        def advance_head(sha, tip="HEAD"):
            gate.git("merge", "--ff-only", "-q", sha)
            integrated = original(sha, tip)
            self.assertFalse(integrated, "the plan must still use the pre-merge HEAD")
            return integrated

        with patch.object(gate, "is_ancestor", advance_head), \
                contextlib.redirect_stdout(io.StringIO()) as output, \
                contextlib.redirect_stderr(io.StringIO()) as errors:
            self.assertEqual(gate.main(), 1)
        self.assertEqual(output.getvalue(), "")
        self.assertIn("HEAD changed", errors.getvalue())

    def test_plan_rejects_main_changes_even_with_identical_tree(self):
        self.plan_inputs()
        sibling = self.enterContext(tempfile.TemporaryDirectory())
        gate.git("worktree", "add", "-qb", "main", sibling, "pi-dev/source")
        gate.git("remote", "add", "origin", ".")
        original = gate.is_ancestor

        def change_main(sha, tip):
            if change == "delete":
                gate.git("-C", sibling, "update-ref", "-d", self.main)
            else:
                gate.git("-C", sibling, "fetch", "-q", "origin", "main")
            return original(sha, tip)

        for change in ("advance", "delete", "create"):
            with self.subTest(change=change), patch.object(gate, "is_ancestor", change_main), \
                    contextlib.redirect_stdout(io.StringIO()) as output, \
                    contextlib.redirect_stderr(io.StringIO()) as errors:
                if change == "create":
                    gate.git("update-ref", "-d", self.main)
                else:
                    gate.git("update-ref", self.main, "HEAD")
                self.assertEqual(gate.main(), 1)
                self.assertEqual(output.getvalue(), "")
                self.assertIn("origin/main changed", errors.getvalue())
                self.assertIn("rerun", errors.getvalue())

    def test_plan_rejects_a_deleted_ready_branch_or_advanced_integrated_branch(self):
        self.plan_inputs()
        ref = "refs/heads/pi-dev/source"
        source = gate.resolve("pi-dev/source")
        head = gate.git("rev-parse", "HEAD").stdout.strip()
        original = gate.is_ancestor

        def move_source(sha, tip):
            integrated = original(sha, tip)
            if integrated:
                gate.git("update-ref", ref, source, sha)
            else:
                gate.git("update-ref", "-d", ref, sha)
            return integrated

        for start in (source, head):
            with self.subTest(start=start), patch.object(gate, "is_ancestor", move_source), \
                    contextlib.redirect_stdout(io.StringIO()) as output, \
                    contextlib.redirect_stderr(io.StringIO()) as errors:
                gate.git("update-ref", ref, start)
                self.assertEqual(gate.main(), 1)
                self.assertEqual(output.getvalue(), "")
                self.assertIn("pi-dev/source changed", errors.getvalue())
                self.assertIn("rerun", errors.getvalue())

    def test_missing_main_requires_fetch(self):
        with self.assertRaisesRegex(gate.IntegrationError, "git fetch origin main"):
            gate.candidate()

    def test_promoted_main_requires_reverse_merge_even_with_identical_tree(self):
        gate.git("switch", "-qc", "promotion")
        gate.git("commit", "--allow-empty", "-qm", "promote")
        promoted = gate.git("rev-parse", "HEAD").stdout.strip()
        gate.git("update-ref", self.main, promoted)
        gate.git("switch", "-q", f"pi-dev/{gate.INTEGRATOR}")
        with self.assertRaisesRegex(gate.IntegrationError, "origin/main"):
            gate.candidate()

        gate.git("merge", "--no-commit", "--no-ff", promoted)
        pending = gate.candidate()
        self.assertEqual(pending["parents"][1], promoted)
        self.assertEqual(pending["origin_main"], promoted)
        gate.git("commit", "-qm", "sync main")
        self.assertEqual(gate.candidate()["origin_main"], promoted)

    def test_sibling_fetch_supersedes_pending_reverse_merge_on_identical_tree(self):
        sibling = self.enterContext(tempfile.TemporaryDirectory())
        gate.git("worktree", "add", "-qb", "main", sibling)
        gate.git("remote", "add", "origin", ".")

        def promote():
            gate.git("-C", sibling, "commit", "--allow-empty", "-qm", "promote")
            gate.git("-C", sibling, "fetch", "-q", "origin", "main")
            return gate.git("rev-parse", self.main).stdout.strip()

        first = promote()
        gate.git("merge", "--no-commit", "--no-ff", first)
        pending = gate.candidate()
        latest = promote()
        self.assertNotEqual(first, latest)
        self.assertEqual(gate.git("rev-parse", "HEAD", "MERGE_HEAD").stdout.splitlines(), pending["parents"])
        self.assertEqual(gate.git("write-tree").stdout.strip(), pending["tree"])
        with self.assertRaisesRegex(gate.IntegrationError, latest):
            gate.candidate()

        gate.git("merge", "--abort")
        gate.git("merge", "--no-commit", "--no-ff", latest)
        self.assertEqual(gate.candidate(), dict(pending, parents=[pending["parents"][0], latest],
                                                origin_main=latest))


class GateTests(unittest.TestCase):
    def setUp(self):
        # Discovery runs inside a real gate. Keep simulated commands and report
        # markers out of its evidence stream; unittest still reports failures.
        self.enterContext(contextlib.redirect_stdout(io.StringIO()))
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.report = self.root / "target/integration/result.json"
        self.binary = self.root / "build/debug/rust-paseo"
        self.binary.parent.mkdir(parents=True)
        self.binary.write_bytes(b"candidate")
        self.binary.chmod(0o700)
        self.branch = "pi-dev/merge-integration-main"
        self.conflicts = ""
        self.untracked = ""
        self.unstaged = ""
        self.head = "a" * 40
        self.origin_main = self.head
        self.source = "b" * 40
        self.tree = "tree-sha"
        self.merge_head = self.root / "MERGE_HEAD"
        for patcher in [patch.object(gate, "ROOT", self.root),
                        patch.object(gate, "TARGET", self.root / "build"),
                        patch.object(gate, "git", side_effect=self.git),
                        patch.object(gate, "fingerprint", return_value="same-tree")]:
            patcher.start()
            self.addCleanup(patcher.stop)

    def git(self, *args, **kwargs):
        output = {("branch", "--show-current"): self.branch,
                  ("diff", "--name-only", "--diff-filter=U"): self.conflicts,
                  ("ls-files", "--others", "--exclude-standard"): self.untracked,
                  ("diff", "--name-only"): self.unstaged,
                  ("rev-parse", "HEAD"): self.head,
                  ("rev-parse", "--verify", "--quiet", "refs/remotes/origin/main^{commit}"): self.origin_main,
                  ("merge-base", "--is-ancestor", self.origin_main, self.head): "",
                  ("write-tree",): self.tree,
                  ("rev-parse", "--path-format=absolute", "--git-path", "MERGE_HEAD"): str(self.merge_head),
                  ("cat-file", "-t", self.source): "commit",
                  ("cat-file", "-t", "c" * 40): "commit",
                  ("cat-file", "-t", "d" * 40): "blob"}[args]
        return subprocess.CompletedProcess(args, 0, output, "")

    def test_profile_only_separates_workspace_packages(self):
        root = Path(__file__).resolve().parents[2]
        manifest = tomllib.loads((root / "Cargo.toml").read_text())
        members = {tomllib.loads((root / member / "Cargo.toml").read_text())["package"]["name"]
                   for member in manifest["workspace"]["members"]}
        overrides = tomllib.loads((root / WORKSPACE[-1]).read_text())
        self.assertEqual(overrides, {"profile": {"dev": {"package": {
            name: {"codegen-units": 256} for name in members
        }}}})

    def test_failed_prebuild_does_not_run_discovery_with_a_stale_binary(self):
        def execute(command, **kwargs):
            return subprocess.CompletedProcess(command, 17 if "--no-run" in command else 0)

        with patch.object(gate.subprocess, "run", side_effect=execute) as run:
            self.assertEqual(gate.run_gate(self.report), 17)
        self.assertFalse(any("discover" in c.args[0] for c in run.call_args_list))
        self.assertNotIn("cli_sha256", json.loads(self.report.read_text()))

    def test_discovery_uses_isolated_snapshot_of_prebuilt_cli(self):
        snapshots = []

        def execute(command, **kwargs):
            env = kwargs["env"]
            if "discover" in command:
                binary = Path(env["PASEO_TEST_BINARY"])
                self.assertEqual(binary.parent, Path(env["HOME"]))
                self.assertEqual(Path(env["PASEO_HOME"]), binary.parent / ".paseo")
                self.assertNotEqual(binary.parent, Path.home())
                self.binary.write_bytes(b"next worktree")
                self.assertEqual(binary.read_bytes(), b"candidate")
                snapshots.append(binary)
            return subprocess.CompletedProcess(command, 0)

        with patch.object(gate.subprocess, "run", side_effect=execute):
            self.assertEqual(gate.run_gate(self.report), 0)
        self.assertEqual(len(snapshots), 1)
        self.assertFalse(snapshots[0].exists())
        report = json.loads(self.report.read_text())
        self.assertEqual(report["cli_sha256"], hashlib.sha256(b"candidate").hexdigest())

    def test_only_workspace_run_keeps_the_shared_target_slot(self):
        phases = []

        def execute(command, **kwargs):
            phases.append((command, kwargs["env"]["RUST_PASEO_SPLIT_TEST"]))
            return subprocess.CompletedProcess(command, 0)

        with patch.dict(gate.os.environ, RUST_PASEO_SPLIT_TEST="1"), \
                patch.object(gate.subprocess, "run", side_effect=execute):
            self.assertEqual(gate.run_gate(self.report), 0)
            self.assertEqual(gate.os.environ["RUST_PASEO_SPLIT_TEST"], "1")
        self.assertEqual([cmd for cmd, split in phases if split != "1"], [["cargo", "test", *WORKSPACE]])
        self.assertIn((["cargo", "test", *WORKSPACE], "0"), phases)

    def test_failed_workspace_tests_stop_before_clippy_and_write_failed_report(self):
        def execute(command, **kwargs):
            self.assertEqual(kwargs["env"]["CARGO_INCREMENTAL"], "1")
            self.assertEqual(kwargs["env"]["RUST_PASEO_ISOLATE_HEAVY_WORKTREES"], "0")
            self.assertEqual(kwargs["env"]["CARGO_TARGET_DIR"], str(self.root / "build"))
            return subprocess.CompletedProcess(command, 23 if command == ["cargo", "test", *WORKSPACE] else 0)
        with patch.object(gate.subprocess, "run", side_effect=execute) as run:
            self.assertEqual(gate.run_gate(self.report), 23)
        report = json.loads(self.report.read_text())
        self.assertFalse(report["passed"])
        self.assertEqual(report["checks"][-1]["command"], ["cargo", "test", *WORKSPACE])
        self.assertFalse(any(c.args[0][:2] == ["cargo", "clippy"] for c in run.call_args_list))

    def test_success_requires_strict_clippy_and_stable_tree(self):
        with patch.dict(gate.os.environ, RUST_PASEO_OFFLOAD="1", RUST_PASEO_DISABLE_SCCACHE="0"), \
                patch.object(gate.subprocess, "run", return_value=subprocess.CompletedProcess([], 0)) as run:
            self.assertEqual(gate.run_gate(self.report), 0)
            self.assertEqual(gate.os.environ["RUST_PASEO_OFFLOAD"], "1")
            self.assertEqual(gate.os.environ["RUST_PASEO_DISABLE_SCCACHE"], "0")
            for call in run.call_args_list:
                env = call.kwargs["env"]
                self.assertEqual(env["RUST_PASEO_OFFLOAD"], "0")
                self.assertEqual(env["RUST_PASEO_DISABLE_SCCACHE"], "1")
        report = json.loads(self.report.read_text())
        self.assertTrue(report["passed"])
        self.assertEqual([check["command"] for check in report["checks"] if "--workspace" in check["command"]], [
            ["cargo", "test", *WORKSPACE, "--no-run"],
            ["cargo", "test", *WORKSPACE],
            ["cargo", "clippy", *WORKSPACE, "--all-targets", "--", "-D", "warnings"],
        ])
        with patch.object(gate.subprocess, "run", return_value=subprocess.CompletedProcess([], 0)), \
                patch.object(gate, "fingerprint", side_effect=["before", "after"]):
            with self.assertRaisesRegex(gate.IntegrationError, "changed during gate"):
                gate.run_gate(self.report)
        self.assertFalse(json.loads(self.report.read_text())["passed"])

    def test_report_identifies_the_staged_tree_and_ordered_parents(self):
        for parents in [[self.head], [self.head, self.source]]:
            if len(parents) == 2:
                self.merge_head.write_text(self.source + "\n")
            with self.subTest(parents=parents), patch.object(
                gate.subprocess, "run", return_value=subprocess.CompletedProcess([], 0)
            ):
                self.assertEqual(gate.run_gate(self.report), 0)
                report = json.loads(self.report.read_text())
                self.assertEqual(report["candidate"], {"tree": self.tree, "parents": parents,
                                                       "origin_main": self.origin_main})
                self.assertEqual(report["after_candidate"], report["candidate"])

    def test_merge_parent_changes_fail_even_with_identical_files_and_index(self):
        for before, after in [(None, self.source), (self.source, None), (self.source, "c" * 40)]:
            if before:
                self.merge_head.write_text(before + "\n")
            else:
                self.merge_head.unlink(missing_ok=True)

            def execute(command, **kwargs):
                if command == ["cargo", "test", *WORKSPACE]:
                    if after:
                        self.merge_head.write_text(after + "\n")
                    else:
                        self.merge_head.unlink()
                return subprocess.CompletedProcess(command, 0)

            with self.subTest(before=before, after=after), patch.object(gate.subprocess, "run", side_effect=execute):
                with self.assertRaisesRegex(gate.IntegrationError, "changed during gate"):
                    gate.run_gate(self.report)
                report = json.loads(self.report.read_text())
                self.assertFalse(report["passed"])
                self.assertNotEqual(report["after_candidate"]["parents"], report["candidate"]["parents"])

    def test_invalid_or_multiple_merge_heads_do_not_start_commands(self):
        for data in ["", "HEAD\n", self.head + "\n", "d" * 40 + "\n", self.source + "\n" + "c" * 40 + "\n"]:
            self.merge_head.write_text(data)
            with self.subTest(data=data), patch.object(
                gate.subprocess, "run", return_value=subprocess.CompletedProcess([], 0)
            ) as run:
                with self.assertRaisesRegex(gate.IntegrationError, "MERGE_HEAD"):
                    gate.run_gate(self.report)
                run.assert_not_called()

    def test_branch_index_and_main_are_rechecked_even_if_worktree_fingerprint_matches(self):
        for attr in ["branch", "head", "tree", "origin_main"]:
            original = getattr(self, attr)

            def execute(command, **kwargs):
                setattr(self, attr, "changed")
                return subprocess.CompletedProcess(command, 0)

            with self.subTest(attr=attr), patch.object(gate.subprocess, "run", side_effect=execute):
                with self.assertRaises(gate.IntegrationError):
                    gate.run_gate(self.report)
                self.assertFalse(json.loads(self.report.read_text())["passed"])
            setattr(self, attr, original)

    def test_wrong_branch_conflicts_untracked_or_external_report_never_run_commands(self):
        with patch.object(gate.subprocess, "run") as run:
            for attr, value in [("branch", "main"), ("conflicts", "Cargo.lock"),
                                ("untracked", "new.rs"), ("unstaged", "old.rs")]:
                previous = getattr(self, attr)
                setattr(self, attr, value)
                with self.assertRaises(gate.IntegrationError):
                    gate.run_gate(self.report)
                setattr(self, attr, previous)
            with self.assertRaises(gate.IntegrationError):
                gate.run_gate(self.root / "outside.json")
            run.assert_not_called()


if __name__ == "__main__":
    unittest.main()
