"""Exercise the workflow's source checks in a disposable Git checkout."""
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import tarfile
import tempfile
import unittest

from evidence import LOAD_PROFILE, ROOT, SUITES, GateError, package, read_record, require_ref_commit
from full_plan import target_pins
from sources import (AUDIT_INPUTS, AUDIT_REQUIREMENTS, HISTORY, RUNTIME, SUITE_INPUTS, WIRING_MODULES,
                     require_clean, source_closure)
from test_gate import action_source, make_elf, metadata_fixture, native_sources
from wiring import GATE, SUITE, load, verify_layout


class CheckoutTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve() / "clean"
        self.root.mkdir()
        self.env = {"HOME": tmp.name, "PATH": os.defpath, "GIT_CONFIG_NOSYSTEM": "1"}
        doc = load()
        verify_layout(doc)
        self.commands = {job: doc["jobs"][job]["steps"][1]["run"] for job in ("qualify", "admit", "publish")}
        self.git("init", "-q")
        (self.root / ".gitignore").write_text("/target/\n")
        for name in RUNTIME:
            path = self.root / name
            path.parent.mkdir(exist_ok=True, parents=True)
            shutil.copyfile(ROOT / name, path)
        self.commit()

    def git(self, *args):
        subprocess.run(["git", *args], cwd=self.root, env=self.env, check=True, capture_output=True)

    def commit(self):
        self.git("add", "-A")
        self.git("-c", "user.name=Local", "-c", "user.email=local@example.invalid", "commit", "-qm", "source checks")

    def audit(self, command, expected):
        result = subprocess.run(["bash", "-ec", command], cwd=self.root, env=self.env, timeout=15,
                                capture_output=True, text=True)
        self.assertEqual(result.returncode, expected, result.stderr)
        return result.stderr

    def test_missing_inputs_are_local_to_one_leg_but_global_at_both_boundaries(self):
        worker = "scripts/benchlib/cpu_lifecycle_worker.py"
        full_inputs = ("scripts/product_cases/catalog/export_plan.py", "scripts/product_cases/catalog/verify_report.py",
                       "scripts/qualification/full/.node-version", "scripts/qualification/full/runtime.py",
                       "scripts/qualification/full/host_operator.py",
                       "scripts/qualification/full/reconcile.py", "scripts/qualification/full/restart-inputs.ls-tree",
                       "scripts/restart_perf/evidence/round4.json", "scripts/qualification/full/browser.py",
                       "scripts/product_cases/common/history_sources.py", "scripts/product_cases/catalog/archived-sources.json",
                       "docs/prd/bug-20261218-7ac681.md", "tests/fixtures/node_compat/v0.18.2.json",
                       "tests/e2e_node_compat.mjs", "tests/fixtures/node_compat/cli-golden.json",
                       "tests/node_compat/controlled-provider.py", "tests/node_compat/node-daemon-worker.mjs",
                       "scripts/relay_bridge_harness.mjs")
        for suite in SUITES:
            error = self.audit(self.commands["qualify"].replace(SUITE, suite), 1)
            self.assertEqual(worker in error, suite == "load")
            for name in full_inputs:
                self.assertEqual(name in error, suite == "full")
            for name in SUITES:
                self.assertEqual(f"scripts/qualification/{name}/run.py" in error, suite == name)
        for job in ("admit", "publish"):
            error = self.audit(self.commands[job], 1)
            for name in SUITES:
                self.assertIn(f"scripts/qualification/{name}/run.py", error)
            self.assertIn(worker, error)
            for name in full_inputs:
                self.assertIn(name, error)
            self.assertIn("publish-candidate.sh", error)
        self.audit(GATE + " verify-suite-sources", 2)
        self.audit(GATE + " verify-clean-checkout --suite smoke", 2)

    def test_dirty_or_missing_shared_input_always_blocks(self):
        (self.root / "scripts/release/deploy.py").unlink()
        commands = [self.commands["qualify"].replace(SUITE, name) for name in SUITES]
        for command in commands:
            self.assertIn("not clean", self.audit(command, 1))
        self.commit()
        for command in commands:
            self.assertIn("scripts/release/deploy.py", self.audit(command, 1))

    def test_ignored_history_entries_block_full_and_both_publication_checks(self):
        directory = self.root / "docs/prd"
        directory.mkdir(parents=True)
        original = directory / "bug-reviewed.md"
        original.write_bytes(b"reviewed")
        history = self.root / HISTORY
        history.parent.mkdir(parents=True)
        pins = {original.name: hashlib.sha256(original.read_bytes()).hexdigest()}
        history.write_text(json.dumps({"sources_sha256": pins}))
        (self.root / ".gitignore").write_text("/docs/prd/bug-local*\n")
        self.commit()
        extra = directory / "bug-local-private.md"
        commands = [self.commands["qualify"].replace(SUITE, "full"), self.commands["admit"], self.commands["publish"]]
        for create in (extra.touch, lambda: extra.symlink_to(original), extra.mkdir):
            create()
            self.git("check-ignore", "-q", str(extra))
            require_clean(self.root)
            for command in commands:
                # Other suite inputs are deliberately absent from this minimal checkout.
                error = self.audit(command, 1)
                self.assertIn("historical regression directory differs: missing=0, untracked=1", error)
                self.assertNotIn(extra.name, error)
            if extra.is_dir():
                extra.rmdir()
            else:
                extra.unlink()
        self.assertNotIn("historical regression", self.audit(commands[0], 1))

    def test_missing_full_does_not_hide_other_broken_dependencies(self):
        for suite in ("smoke", "load"):
            path = self.root / f"scripts/qualification/{suite}/run.py"
            path.parent.mkdir()
            path.write_text(f"import missing_{suite}_helper\ndriver = HERE / '{suite}.mjs'\n")
        catalog = self.root / "scripts/product_cases/catalog"
        catalog.mkdir(parents=True)
        (catalog / "history.json").write_text('{}')
        (catalog / "snapshot.json").write_text('{}')
        self.commit()
        for label in (*SUITES, "admit", "publish"):
            global_check = label in ("admit", "publish")
            command = self.commands[label] if global_check else self.commands["qualify"].replace(SUITE, label)
            error = self.audit(command, 1)
            with self.subTest(label=label):
                for reason in ("full/run.py", "historical regression source pins", "snapshot schema", "full/inventory.json"):
                    self.assertEqual(reason in error, global_check or label == "full", error)
                for suite in ("smoke", "load"):
                    for reason in (f"missing_{suite}_helper", f"{suite}.mjs"):
                        self.assertEqual(reason in error, global_check or label == suite, error)

    def load_inputs(self):
        for name in SUITE_INPUTS["load"]:
            path = self.root / name
            path.parent.mkdir(exist_ok=True, parents=True)
            path.write_text("# incomplete local test module\n")
        return self.root / "scripts/qualification/load/checks.py"

    def test_wiring_checks_load_sources_before_import(self):
        native_sources(self.root)
        for name in ("scripts/qualification/gate/test_gate.py", "scripts/tests/test_release_pipeline.py"):
            path = self.root / name
            path.parent.mkdir(exist_ok=True, parents=True)
            shutil.copyfile(ROOT / name, path)
        checks = self.load_inputs()
        runner = checks.with_name("run.py")
        marker = self.root.parent / "validator-imported"
        checks.write_text("from pathlib import Path\n(Path.home() / 'validator-imported').touch()\n")
        self.commit()

        def probe(case, expected):
            # A new interpreter exercises both the direct call and the report
            # signer without reusing modules imported by a previous run.
            with self.subTest(case=case):
                marker.unlink(missing_ok=True)
                result = subprocess.run(
                    [sys.executable, "-B", "-m", "unittest", "-b",
                     "test_gate.EvidenceTests.test_load_needs_real_sample_audit"],
                    cwd=self.root / "scripts/qualification/gate", env=self.env, timeout=90,
                    capture_output=True, text=True)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(marker.exists(), expected)

        checks.write_text(checks.read_text() + "# uncommitted\n")
        probe("dirty checkout", False)
        runner.unlink()
        self.commit()
        probe("missing runner", False)
        runner.write_text("import missing_load_dependency\n")
        self.commit()
        probe("missing transitive import", False)
        runner.write_text("import checks\n")
        self.commit()
        probe("complete load sources", True)

    def test_default_reports_load_audit_even_when_full_is_missing(self):
        directory = self.root / "scripts/qualification/gate"
        for name in WIRING_MODULES:
            (directory / f"{name}.py").write_text(
                "import unittest\nclass Sample(unittest.TestCase):\n    def test_control(self): pass\n")
        checks = self.load_inputs()
        checks.write_text("FROZEN = {}\nPROCESS_CHECKS = TIMEOUT_PHASES = ()\n")
        self.commit()

        def blocked(*args):
            result = subprocess.run([sys.executable, "-B", directory / "verify.py", *args],
                                    cwd=self.root, env=self.env, capture_output=True, text=True, timeout=20)
            self.assertEqual(result.returncode, 1, result.stderr)
            self.assertIn("Wiring self-test passed", result.stdout)
            self.assertIn("Release blocked (verify)", result.stderr)
            self.assertNotIn("Candidate source checks passed", result.stdout)
            self.assertEqual([line.split()[1] for line in result.stdout.splitlines() if line.startswith("Source ")],
                             ["audit", "full", "smoke", "load", "admit", "publish"])
            return result.stderr

        error = blocked()
        self.assertIn("full/run.py", error)
        self.assertIn("load: unexpected frozen workload", error)
        checks.write_text("raise SystemExit(0)\n")
        self.assertIn("not clean", blocked())
        early = "load: public benchmark validator exited early"
        command = self.commands["qualify"].replace(SUITE, "load")
        for fault in ("raise SystemExit(0)", "import os; os._exit(0)", "import os; os._exit(7)",
                      """import os; print('{"ok":true}', flush=True); os._exit(0)"""):
            checks.write_text(fault + "\n")
            self.commit()
            with self.subTest(fault=fault, stage="before download"):
                self.assertIn(early, self.audit(command, 1))
            with self.subTest(fault=fault, stage="local"):
                error = blocked("verify")
                self.assertIn("full/run.py", error)
                self.assertIn(early, error)
        for job in ("admit", "publish"):
            self.assertIn("full/run.py", self.audit(self.commands[job], 1))
        (checks.parent / "run.py").unlink()
        self.commit()
        error = blocked()
        self.assertIn("load/run.py", error)
        self.assertNotIn("exited early", error)

    def test_candidate_source_checks_require_the_event_checkout(self):
        directory = self.root / "scripts/qualification/gate"
        for name in WIRING_MODULES:
            (directory / f"{name}.py").write_text(
                "import unittest\nclass Sample(unittest.TestCase):\n    def test_control(self): pass\n")
        self.commit()
        sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=self.root, env=self.env, text=True).strip()

        def verify(args, **extra):
            return subprocess.run([sys.executable, "-B", directory / "verify.py", *args], cwd=self.root,
                                  env=dict(self.env, GITHUB_ACTIONS="true", **extra),
                                  capture_output=True, text=True, timeout=30)

        for args in ([], ["verify", "--locked-yaml"], ["verify-source-steps"], ["verify-audit-sources"],
                     ["verify-suite-sources", "--suite", "smoke"], ["verify-clean-checkout"]):
            for event in ({}, {"GITHUB_SHA": "0" * 40}):
                with self.subTest(args=args, event=event):
                    result = verify(args, **event)
                    self.assertEqual(result.returncode, 1, result.stderr)
                    self.assertIn("checkout does not match GitHub SHA", result.stderr)
                    self.assertNotIn("Wiring self-test", result.stdout)
        # The same commit passes wiring but lacks the public suite inputs.
        for args in ([], ["verify"], ["verify-source-steps"]):
            with self.subTest(args=args):
                result = verify(args, GITHUB_SHA=sha)
                self.assertEqual(result.returncode, 1, result.stderr)
                self.assertEqual("Wiring self-test passed" in result.stdout, args != ["verify-source-steps"])
                self.assertIn(f"Checking candidate sources at {sha}", result.stdout)
                self.assertEqual([line.split()[1] for line in result.stdout.splitlines() if line.startswith("Source ")],
                                 ["audit", "full", "smoke", "load", "admit", "publish"])
                self.assertIn("source checks failed", result.stderr)

    def test_source_steps_require_fresh_completion_on_the_same_commit(self):
        # Only smoke is complete. Neither an early zero nor a late failure can
        # replace its success, and a new commit must not join the current run.
        runner = self.root / "scripts/qualification/smoke/run.py"
        runner.parent.mkdir()
        runner.write_text("raise AssertionError('must not execute')\n")
        directory = self.root / "scripts/qualification/gate"
        with (directory / "sources.py").open("a") as module:
            module.write("""
if 'verify-suite-sources' in sys.argv and 'smoke' in sys.argv:
    fault = os.environ['SOURCE_FAULT']
    if fault == 'early':
        print('Source smoke exit=0 passed', flush=True)
        os._exit(0)
    if fault == 'late':
        import atexit
        atexit.register(os._exit, 7)
    if fault == 'changed':
        subprocess.run(['git', '-c', 'user.name=Local', '-c', 'user.email=local@example.invalid',
                        'commit', '--allow-empty', '-qm', 'move HEAD'], check=True)
""")
        self.commit()
        for fault, expected in (("none", "exit=0 passed"), ("early", "exit=0 incomplete or changed checkout failed"),
                                ("late", "exit=7 failed"), ("changed", "exit=0 incomplete or changed checkout failed")):
            with self.subTest(fault=fault):
                result = subprocess.run([sys.executable, "-B", directory / "verify.py", "verify-source-steps"],
                                        cwd=self.root, env=dict(self.env, SOURCE_FAULT=fault), timeout=30,
                                        capture_output=True, text=True)
                self.assertEqual(result.returncode, 1, result.stderr)
                self.assertNotIn("Wiring self-test", result.stdout)
                self.assertIn("Source smoke " + expected, result.stdout.splitlines())
                self.assertIn("Source admit exit=1 failed", result.stdout)
                self.assertIn("Source publish exit=1 failed", result.stdout)
                self.assertNotIn("must not execute", result.stderr)

    def test_full_runner_alone_cannot_replace_discovery_or_fixture_inputs(self):
        runner = self.root / "scripts/qualification/full/run.py"
        runner.parent.mkdir()
        runner.write_text("raise SystemExit(0)\n")
        self.commit()
        for job in ("qualify", "admit", "publish"):
            error = self.audit(self.commands[job].replace(SUITE, "full"), 1)
            for name in ("full/discover.py", "full/ledger.py", "full/lifecycle_peer.py",
                         "full/inventory.json", "full/reporter.mjs",
                         "full/extension_plan.py", "full/package-lock.json", "scripts/qualification/support/cargo_queue.py",
                         "metrics_contract/alerts.yml", "sdk/rust/Cargo.lock", "sdk/rust/verify.py"):
                self.assertIn(name, error)

    def test_full_browser_helper_is_audited_even_without_a_browser_run(self):
        helper = self.root / "scripts/qualification/full/browser.py"
        helper.parent.mkdir()
        helper.write_text("import missing_browser_fixture\nraise AssertionError('must not execute')\n")
        self.commit()
        for job in ("qualify", "admit", "publish"):
            error = self.audit(self.commands[job].replace(SUITE, "full"), 1)
            self.assertIn("import not present in public sources: missing_browser_fixture", error)
            self.assertNotIn("must not execute", error)

    def test_load_source_step_rejects_old_modules_before_download(self):
        # All paths are present. Import the partial contracts in a fresh
        # interpreter through the YAML step. No benchmark runs or issues data.
        checks = self.load_inputs()
        command = self.commands["qualify"].replace(SUITE, "load")
        model = "scripts/benchlib/model.py"
        driver = (ROOT / model).read_text()
        (self.root / model).write_text(driver)
        process = ("tree_clock_complete", "provider_samples_complete", "process_accounting_complete")
        phases = ("before_dispatch", "awaiting_result", "late_result")
        for current, times, reason in (((), phases, "process checks"), (process, (), "timeout phases"),
                                       (process, phases, "live executable observer unavailable")):
            checks.write_text(f"FROZEN = {LOAD_PROFILE!r}\nPROCESS_CHECKS = {current!r}\nTIMEOUT_PHASES = {times!r}\n")
            self.commit()
            with self.subTest(reason=reason):
                self.assertIn(reason, self.audit(command, 1))
        # Keep the auditor's profile intact and reduce only the real driver's
        # default. The YAML pre-download step must detect the disagreement.
        (self.root / model).write_text(driver.replace("max_inflight: int = 256", "max_inflight: int = 255"))
        self.commit()
        self.assertIn("unexpected driver workload", self.audit(command, 1))
        (self.root / model).write_text(driver)
        checks.with_name("observe.py").write_text("def live_executable(): raise AssertionError\n")
        profile = checks.read_text()
        for name in ("stream_budget", "stream_schedule"):
            checks.write_text(profile + f"def {name}(): raise AssertionError\n")
            self.commit()
            with self.subTest(only=name):
                self.assertIn("stream schedule audit unavailable", self.audit(command, 1))
        # Updating only the observer or only the validator leaves a gap.
        observer = checks.with_name("observe.py")
        initial = observer.read_text()
        profile += "def stream_budget(): raise AssertionError\ndef stream_schedule(): raise AssertionError\n"
        for missing in ("sample", "peer_progress"):
            checks.write_text(profile + ("" if missing == "peer_progress" else "def peer_progress(): raise AssertionError\n"))
            observer.write_text(initial + ("" if missing == "sample" else
                                           "class PeerObserver:\n    def sample(self): raise AssertionError\n"))
            self.commit()
            with self.subTest(missing=missing):
                self.assertIn("continuous peer observation or audit unavailable", self.audit(command, 1))

        release = self.root / "scripts/benchlib/release.py"
        peer = self.root / "scripts/fixtures/bench_pi_peer.py"
        alternate = self.root / "target/private-copy.py"
        alternate.parent.mkdir()
        alternate.write_bytes(peer.read_bytes())
        self.git("check-ignore", "-q", str(alternate))
        observer.write_text(initial + "class PeerObserver:\n    def sample(self): raise AssertionError\n")
        profile += "def peer_progress(): raise AssertionError\nvalidate_report = None\n"
        for driver_peer, auditor_peer in ((alternate, alternate), (alternate, peer), (peer, alternate), (peer, peer)):
            release.write_text(f"from pathlib import Path\nPEER = Path({str(driver_peer)!r})\n")
            checks.write_text(profile + f"from pathlib import Path\nPEER = Path({str(auditor_peer)!r})\n")
            self.commit()
            with self.subTest(driver=driver_peer.name, auditor=auditor_peer.name):
                error = self.audit(command, 1)
                self.assertIn("incomplete public benchmark validator" if driver_peer == auditor_peer == peer
                              else "offline peer", error)
                self.assertNotIn(alternate.name, error)

    def test_full_checks_discovery_imports_without_running_host_utilities(self):
        tests = self.root / "scripts/tests"
        tests.mkdir()
        loader = ("import importlib.util\nfrom pathlib import Path\n"
                  "SPEC = importlib.util.spec_from_file_location('tool', {})\n"
                  "SPEC.loader.exec_module(importlib.util.module_from_spec(SPEC))\n")
        preview = "scripts/release/auto_deploy_preview.py"
        cross = "scripts/release/cross_build.py"
        (tests / "test_preview.py").write_text(
            f"def helper(): return Path('{preview}')\n" + loader.format("helper()"))
        (tests / "test_cross.py").write_text(loader.format("Path(__file__).parents[1] / 'release/cross_build.py'")
                                            + "class Tests:\n    def test_fixture(self): Path('scripts/release/example.py')\n")
        # Neither module contains a contiguous release/ literal.
        (tests / "test_split_preview.py").write_text(
            "def helper(): return Path('scripts', 'release', 'split_preview.py')\n" + loader.format("helper()"))
        (tests / "test_split_cross.py").write_text(
            loader.format("Path(__file__).parents[1] / 'release' / 'split_cross.py'"))
        (tests / "test_preview_helper.py").write_text(
            "def _preview_script(root):\n"
            "    relative = Path('scripts', 'release', 'local_preview.py')\n"
            "    local = root / relative\n"
            "    if local.is_file() or not (root / '.git').is_file():\n"
            "        return local\n"
            "    raise AssertionError('never follow a host fallback')\n"
            "SCRIPT = _preview_script(Path(__file__).resolve().parents[2])\n" + loader.format("SCRIPT"))
        (tests / "test_example.py").write_text("from pathlib import Path\nexample = Path('scripts/release/example.py')\n")
        # A private local copy should neither satisfy discovery nor be imported.
        (self.root / ".gitignore").write_text(f"/{preview}\n")
        (self.root / preview).write_text("from pathlib import Path\nPath('host-tool-invoked').touch()\n")
        self.commit()
        for label in (*SUITES, "admit", "publish"):
            command = self.commands.get(label, self.commands["qualify"].replace(SUITE, label))
            error = self.audit(command, 1)
            for name in (cross, preview, "scripts/release/split_preview.py", "scripts/release/split_cross.py",
                         "scripts/release/local_preview.py"):
                with self.subTest(label=label, name=name):
                    self.assertEqual(name in error, label in ("full", "admit", "publish"), error)
            self.assertNotIn("scripts/release/example.py", error)
        self.git("add", "--force", preview)
        (self.root / cross).write_text("import missing_cross_input\n")
        self.commit()
        error = self.audit(self.commands["admit"], 1)
        self.assertIn("missing_cross_input", error)
        self.assertNotIn(preview, error)
        self.assertFalse((self.root / "host-tool-invoked").exists())

    def test_discovery_follows_the_loaded_paths_and_imported_peer(self):
        tests = self.root / "scripts/tests"
        tests.mkdir()
        driver = self.root / "scripts/benchlib/release.py"
        driver.parent.mkdir()
        driver.write_text("from pathlib import Path\n"
                          "PEER = Path(__file__).resolve().parents[1] / 'fixtures/other_peer.py'\n"
                          "Path('driver-invoked').touch()\n")
        (tests / "test_paths.py").write_text(
            "from pathlib import Path\nimport importlib.util\nfrom benchlib.release import PEER as peer\n"
            "from importlib.util import spec_from_file_location as load_spec\n"
            "ROOT = Path(__file__).resolve().parents[2]\n"
            "SCRIPTS = Path(__file__).resolve().parents[1]\n"
            "PROFILE: Path = SCRIPTS / 'other_profile.py'\n"
            "unused = Path('scripts/release/unused.py')\n"
            "def unrelated(): return Path('scripts/release/unrelated.py')\n"
            "a = importlib.util.spec_from_file_location('candidate', ROOT / '.github/scripts/candidate.py')\n"
            "b = importlib.util.spec_from_file_location('integration', Path(__file__).resolve().parents[1] / 'other.py')\n"
            "c = load_spec('profile', location=PROFILE)\n"
            "d = importlib.util.spec_from_file_location('peer', peer)\n"
            "PROFILE = SCRIPTS / 'later.py'\n")
        self.commit()
        candidate = ".github/scripts/candidate.py"
        for label in (*SUITES, "admit", "publish"):
            command = self.commands.get(label, self.commands["qualify"].replace(SUITE, label))
            error = self.audit(command, 1)
            with self.subTest(label=label):
                for name in (candidate, "scripts/other.py", "scripts/other_profile.py", "scripts/fixtures/other_peer.py"):
                    self.assertEqual(name in error, label in ("full", "admit", "publish"), name)
                for name in ("unused.py", "unrelated.py", "later.py"):
                    self.assertNotIn(name, error)
        path = self.root / candidate
        path.parent.mkdir(parents=True)
        path.write_text("import pipeline\nimport missing_candidate_input\n")
        self.commit()
        error = self.audit(self.commands["admit"], 1)
        self.assertIn("import not present in public sources: missing_candidate_input", error)
        self.assertFalse((self.root / "driver-invoked").exists())

    def test_unknown_and_external_discovery_paths_fail_closed(self):
        tests = self.root / "scripts/tests"
        tests.mkdir()
        (tests / "test_valid.py").write_text(
            "import importlib.util\n"
            "spec = importlib.util.spec_from_file_location('other', 'scripts/also_missing.py')\n")
        for location in ("Path('/private-location.py')", "Path('scripts/../private-location.py')",
                         "resolve_from_host('private-location.py')", "UNKNOWN"):
            (tests / "test_unresolved.py").write_text(
                "from pathlib import Path\nimport importlib.util\n"
                "unused = Path('scripts/release/unused.py')\n"
                f"spec = importlib.util.spec_from_file_location('tool', {location})\n")
            self.commit()
            with self.subTest(location=location):
                error = self.audit(self.commands["qualify"].replace(SUITE, "full"), 1)
                self.assertIn("test_unresolved.py:4: unresolved public test loader", error)
                self.assertIn("scripts/also_missing.py", error)
                self.assertNotIn("private-location", error)
                self.assertNotIn("unused.py", error)

    def test_build_checks_public_requirements_before_install(self):
        audit = load()["jobs"]["build"]["steps"][2]["run"]
        prefix, install = audit.split('python3 -m venv "$RUNNER_TEMP/audit"')
        self.assertIn("verify-audit-sources", prefix)
        self.assertIn("pip --isolated install", install)
        # Exercise the exact prefix with no PyYAML or pip on the import path.
        runner = Path(self.env["HOME"]) / "runner temp"
        runner.mkdir()
        self.env["RUNNER_TEMP"] = str(runner)
        command = ('export GITHUB_ACTIONS=true GITHUB_SHA="$(git rev-parse --verify HEAD)"\n'
                   + prefix.replace("python3 -B", "python3 -S -B"))

        def copy_inputs(names):
            for name in names:
                path = self.root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(ROOT / name, path)

        # These files are read by the tests without an ordinary Python import.
        direct = {"crates/paseo-cli/Cargo.toml", "crates/paseo-cli/src/lib.rs",
                  "sdk/rust/Cargo.toml", "sdk/rust/src/lib.rs", "scripts/benchlib/model.py",
                  "scripts/fixtures/bench_pi_peer.py",
                  ".github/scripts/resolve_release_version.py", ".github/scripts/generate_release_notes.py"}
        copy_inputs(AUDIT_INPUTS - RUNTIME - direct)
        self.assertIn("not clean", self.audit(command, 1))
        self.commit()
        missing = self.audit(command, 1)
        for name in direct:
            self.assertIn(name, missing)
        copy_inputs(direct)
        self.commit()
        self.audit(command, 0)
        self.assertEqual(list(runner.iterdir()), [])
        sources = self.root / "scripts/qualification/gate/sources.py"
        original = sources.read_text()
        with sources.open("a") as module:
            module.write("""
if 'verify-audit-sources' in sys.argv:
    import atexit
    fault = os.environ.get('AUDIT_FAULT')
    receipt = Path(sys.argv[-1])
    if fault == 'early':
        os._exit(0)
    if fault == 'late':
        atexit.register(os._exit, 7)
    if fault == 'wrong_sha':
        import json
        receipt.write_text(json.dumps({"argv": ["verify-audit-sources"], "sha": "0" * 40},
                                      separators=(',', ':')) + '\\n')
        os._exit(0)
    if fault == 'linked':
        def link_result():
            receipt.symlink_to(receipt.rename(receipt.with_name('actual.json')))
        atexit.register(link_result)
""")
        self.commit()
        for fault, status in (("early", 1), ("wrong_sha", 1), ("linked", 1), ("late", 7)):
            with self.subTest(fault=fault):
                self.env["AUDIT_FAULT"] = fault
                error = self.audit(command, status)
                if status == 1:
                    self.assertIn("Incomplete source audit or checkout differs from trigger", error)
                self.assertEqual(list(runner.iterdir()), [])
        self.env.pop("AUDIT_FAULT")
        self.audit(command, 0)
        sources.write_text(original)
        self.commit()
        lock = self.root / AUDIT_REQUIREMENTS
        for data in ("PyYAML\n", "PyYAML==6.0.1\n", "-r private.txt\n",
                     "PyYAML==6.0.2\n--find-links file:///private\n"):
            lock.write_text(data)
            self.commit()
            with self.subTest(data=data):
                error = self.audit(command, 1)
                self.assertIn("unreviewed gate requirements", error)
                self.assertNotIn("private", error)
        for job in ("qualify", "admit", "publish"):
            error = self.audit(self.commands[job].replace(SUITE, "full"), 1)
            self.assertIn("unreviewed gate requirements", error)
        for suite in ("smoke", "load"):
            self.assertNotIn(AUDIT_REQUIREMENTS, self.audit(self.commands["qualify"].replace(SUITE, suite), 1))
        lock.unlink()
        self.commit()
        self.assertIn(AUDIT_REQUIREMENTS, self.audit(command, 1))
        lock.symlink_to("verify.py")
        self.commit()
        self.assertIn("linked source", self.audit(command, 1))
        lock.unlink()
        shutil.copyfile(ROOT / AUDIT_REQUIREMENTS, lock)
        (lock.parent / "test_outputs.py").unlink()
        self.commit()
        self.assertIn("test_outputs.py", self.audit(command, 1))

    def test_wiring_requires_completion_after_discovery_and_cleanup(self):
        directory = self.root / "scripts/qualification/gate"
        sample = "import unittest\nclass Sample(unittest.TestCase):\n    def test_control(self): pass\n"
        for name in WIRING_MODULES:
            (directory / f"{name}.py").write_text(sample)
        path = directory / "test_outputs.py"

        def verify(*args):
            return subprocess.run([sys.executable, "-B", directory / "verify.py", *args],
                                  cwd=self.root, env=self.env, text=True, capture_output=True, timeout=20)

        # A successful prior invocation must not cover an incomplete run.
        first = verify("verify-workflow")
        self.assertEqual(first.returncode, 0, first.stderr)
        self.assertIn("Wiring self-test passed", first.stdout)
        for hook in ("def load_tests(loader, tests, pattern): raise SystemExit(0)",
                     "def setUpModule(): raise SystemExit(0)",
                     "def tearDownModule(): raise SystemExit(0)",
                     "def tearDownModule(): import os; os._exit(0)",
                     # A complete result must not override a later process failure.
                     "import atexit, os\natexit.register(os._exit, 7)",
                     "def setUpModule(): raise SystemExit('private exit payload')",
                     "    @classmethod\n    def setUpClass(cls): raise SystemExit(0)"):
            with self.subTest(hook=hook):
                path.write_text(sample + hook + "\n")
                result = verify("verify-workflow")
                self.assertEqual(result.returncode, 1, result.stderr)
                self.assertIn("incomplete wiring tests", result.stderr)
                self.assertNotIn("Wiring self-test passed", result.stdout)
                self.assertNotIn("private exit payload", result.stdout + result.stderr)
        path.write_text(sample + "def load_tests(loader, tests, pattern): import os; os._exit(0)\n")
        for args in ((), ("verify",)):
            with self.subTest(args=args):
                result = verify(*args)
                self.assertEqual(result.returncode, 1, result.stderr)
                self.assertIn("incomplete wiring tests", result.stderr)
                self.assertNotIn("Wiring self-test passed", result.stdout)

    def test_wiring_rejects_incomplete_discovery_and_nonsuccesses(self):
        directory = self.root / "scripts/qualification/gate"

        def verify():
            return subprocess.run([sys.executable, "-B", directory / "verify.py", "verify-workflow"],
                                  cwd=self.root, env=self.env, text=True, capture_output=True, timeout=20)

        def rejected(reason):
            result = verify()
            self.assertEqual(result.returncode, 1, result.stderr)
            self.assertIn(reason, result.stderr)
            self.assertNotIn("Wiring self-test passed", result.stdout)

        rejected("no wiring tests discovered")
        sample = "import unittest\nclass Sample(unittest.TestCase):\n    def test_control(self): pass\n"
        for name in WIRING_MODULES:
            (directory / f"{name}.py").write_text(sample)
        path = directory / "test_outputs.py"
        filtered = (sample + "    def test_required(self): self.fail()\n"
                    "def load_tests(loader, tests, pattern):\n"
                    "    return unittest.TestSuite([Sample('test_control')])\n")
        for case, body in (
            ("empty module", "import unittest\n"),
            ("skipped module", "import unittest\nraise unittest.SkipTest('disabled')\n"),
            ("skipped case", sample + "    def test_skip(self): self.skipTest('disabled')\n"),
            ("expected failure", sample + "    @unittest.expectedFailure\n    def test_bad(self): self.fail()\n"),
            ("unexpected success", sample + "    @unittest.expectedFailure\n    def test_bad(self): pass\n"),
            ("repeated ID", sample + "def load_tests(loader, tests, pattern): return unittest.TestSuite([tests, "
                                    "loader.loadTestsFromTestCase(Sample)])\n"),
            ("filtered", filtered),
            ("same count, different IDs", sample + "    def test_required(self): self.fail()\n"
             "Sample.test_other = Sample.test_control\ndel Sample.test_required\n"),
            ("failure", sample + "    def test_bad(self): self.fail()\n"),
        ):
            with self.subTest(case=case):
                path.write_text(body)
                rejected("incomplete wiring tests")
        path.write_text(sample + "    def test_control(self): pass\n")
        rejected("duplicate wiring declaration")
        path.write_text(sample + "    async def test_async(self): self.fail()\n")
        rejected("expected synchronous wiring test")
        # unittest can mark the right ID as passed without entering the method.
        # Discovery can also replace the method after the AST check.
        for body in ("yield 1", "yield from ()"):
            with self.subTest(body=body):
                path.write_text(sample + f"    def test_required(self): self.fail(); {body}\n")
                rejected("expected synchronous wiring test: test_outputs.Sample.test_required")
        for definition in ("def deferred(self): yield 1", "async def deferred(self): self.fail()",
                           "async def deferred(self): yield 1"):
            with self.subTest(definition=definition):
                path.write_text(sample + definition + "\nSample.test_control = deferred\n")
                rejected("expected synchronous wiring test: test_outputs.Sample.test_control")
        path.write_text(sample + "    def test_nested(self):\n        def values(): yield 1\n"
                                 "        self.assertEqual(list(values()), [1])\n")
        result = verify()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("Wiring self-test passed", result.stdout)
        path.unlink()
        rejected("modules without passes=['test_outputs']")

    def build_prefix(self):
        doc = load()
        verify_layout(doc)
        build = doc["jobs"]["build"]["steps"][-2]["run"]
        sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=self.root, env=self.env, text=True).strip()
        self.env.update(**action_source(sha), ARCH=platform.machine(), GITHUB_ACTIONS="true", GITHUB_JOB="build",
                        GITHUB_SHA=sha, GITHUB_RUN_ID="321", GITHUB_RUN_ATTEMPT="2")
        return build.split("cargo build", 1)[0]

    def test_build_requires_explicit_non_deletion_on_push(self):
        before_cargo = self.build_prefix()
        sha = self.env["GITHUB_SHA"]
        for name, kind in (("main", "branch"), ("v1.0.0", "tag")):
            self.env.update(action_source(sha, "push", name, kind))
            self.audit(before_cargo, 0)
            for flag in (None, "true", "null", '"false"', "0"):
                with self.subTest(ref=name, deleted=flag):
                    if flag is None:
                        self.env.pop("PUSH_DELETED")
                    else:
                        self.env["PUSH_DELETED"] = flag
                    self.assertIn("deleted or unconfirmed push ref", self.audit(before_cargo, 1))
            self.env.update(action_source(sha, "workflow_dispatch", name, kind))
            self.audit(before_cargo, 0)

    def test_publish_requires_the_exact_ref_at_the_candidate_commit(self):
        self.build_prefix()
        sha = self.env["GITHUB_SHA"]
        # Exercise real Git ref matching with disposable branches only.
        self.git("branch", "refs/tags/v1.0.0")
        branch = "refs/heads/refs/tags/v1.0.0"
        require_ref_commit(self.root, branch, sha)
        with self.assertRaisesRegex(GateError, "no longer points"):
            require_ref_commit(self.root, branch, "0" * 40)
        runner = self.root.parent / "runner temp"
        runner.mkdir()
        self.env.update(GITHUB_JOB="publish", GATE_NEEDS="{}", RUNNER_TEMP=str(runner))
        steps = load()["jobs"]["publish"]["steps"]
        guard, helper = steps[-1]["run"].rstrip().rsplit("\n", 1)
        self.assertEqual(helper, "bash .github/scripts/publish-candidate.sh")
        for event in ("push", "workflow_dispatch"):
            self.env.update(action_source(sha, event, "v1.0.0", "tag"))
            for stage, command in (("recheck", steps[-2]["run"]), ("check-assets", guard)):
                with self.subTest(event=event, stage=stage):
                    self.assertIn(f"Release blocked ({stage}): GateError: missing or unverifiable release tag",
                                  self.audit(command, 1))
                    self.assertEqual(list(runner.iterdir()), [])

    def test_build_requires_a_clean_start_and_only_a_new_archive_at_seal(self):
        before_cargo = self.build_prefix()
        self.audit(before_cargo, 0)
        sha = self.env["GITHUB_SHA"]
        self.env["GITHUB_SHA"] = "d" * 40
        self.assertIn("checkout does not match", self.audit(before_cargo, 1))
        self.env["GITHUB_SHA"] = sha
        self.env["ARCH"] = "x86_64" if platform.machine() == "aarch64" else "aarch64"
        self.assertIn("non-native", self.audit(before_cargo, 1))
        self.env["ARCH"] = platform.machine()
        folder = self.root / "package"
        folder.mkdir()
        name = package(self.env["ARCH"])
        (folder / name).write_bytes(b"existing archive")
        self.assertIn("not clean", self.audit(before_cargo, 1))
        require_clean(self.root, built=name)
        self.git("add", "package")
        with self.assertRaisesRegex(GateError, "only a new untracked archive"):
            require_clean(self.root, built=name)
        self.commit()
        with self.assertRaisesRegex(GateError, "only a new untracked archive"):
            require_clean(self.root, built=name)

    def test_hidden_tracked_changes_block_build_seal_suites_and_publication(self):
        source = self.root / "crates/paseo-cli/src/main.rs"
        source.parent.mkdir(parents=True)
        source.write_text("fn main() {}")
        self.commit()
        before = self.build_prefix()
        commands = [before, self.commands["admit"], self.commands["publish"],
                    *(self.commands["qualify"].replace(SUITE, suite) for suite in SUITES)]
        name = package(self.env["ARCH"])
        archive = self.root / "package" / name
        archive.parent.mkdir()
        for flag in ("assume-unchanged", "skip-worktree"):
            self.git("update-index", "--" + flag, "--", str(source))
            index = self.root / ".git/index"
            saved = index.read_bytes()
            try:
                self.audit(before, 0)
                original = source.read_bytes()
                source.write_text("private fixture contents")
                self.git("--no-optional-locks", "diff", "--quiet", "HEAD")
                for command in commands:
                    error = self.audit(command, 1)
                    self.assertIn("tracked checkout differs", error)
                    self.assertNotIn("private", error)
                    self.assertNotIn(source.name, error)
                archive.write_bytes(b"test only")
                with self.assertRaisesRegex(GateError, "tracked checkout differs"):
                    require_clean(self.root, built=name)
                archive.unlink()
                source.unlink()
                with self.assertRaisesRegex(GateError, "tracked checkout differs"):
                    require_clean(self.root, downloaded=True, staged=True)
                source.write_bytes(original)
                self.assertEqual(index.read_bytes(), saved)
            finally:
                self.git("update-index", "--no-" + flag, "--", str(source))
        self.audit(before, 0)

    def test_cargo_inputs_must_be_tracked_in_their_own_workspace(self):
        native_sources(self.root)
        self.commit()
        directory = metadata_fixture(self.root, self.root.parent / "metadata")
        target_pins(self.root, directory)
        for kind, other in (("rust", "sdk"), ("sdk", "rust")):
            path = directory / f"{kind}.json"
            original = path.read_bytes()
            foreign = read_record(directory / f"{other}.json")["packages"][0]
            for field in ("manifest_path", "src_path"):
                for ignored in (True, False):
                    data = json.loads(original)
                    package = data["packages"][0]
                    row, other_row = ((package, foreign) if field == "manifest_path"
                                      else (package["targets"][0], foreign["targets"][0]))
                    if ignored:
                        extra = Path(row[field]).parent / "ignored" / Path(row[field]).name
                        extra.parent.mkdir(exist_ok=True)
                        (self.root / ".git/info/exclude").write_text("ignored/\n")
                        shutil.copyfile(row[field], extra)
                        row[field] = str(extra)
                    else:
                        row[field] = other_row[field]
                    path.write_text(json.dumps(data))
                    require_clean(self.root)
                    with self.subTest(kind=kind, field=field, ignored=ignored), self.assertRaisesRegex(
                            GateError, "foreign Cargo"):
                        target_pins(self.root, directory)
            path.write_bytes(original)
        target_pins(self.root, directory)

    def packaging_fixture(self):
        doc = load()
        verify_layout(doc)
        build = doc["jobs"]["build"]["steps"][-2]["run"]
        # Exercise everything after Cargo metadata in the actual workflow, including
        # native validation and the independently emitted build receipt.
        packaging = build[build.index('stage="$(mktemp -d)"'):]
        arch = platform.machine()
        target = arch + "-unknown-linux-gnu"
        native_sources(self.root)
        self.commit()
        sha = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=self.root, env=self.env, text=True).strip()
        tmp = self.root.parent
        binary = make_elf(tmp / "cli", "offline")
        return packaging, arch, target, sha, tmp, binary

    def test_packaged_members_are_independent_of_runner_umask(self):
        packaging, arch, target, sha, tmp, binary = self.packaging_fixture()
        for mask, event, ref, kind in ((0o077, "push", "main", "branch"),
                                       (0o002, "push", "v1.0.0", "tag"),
                                       (0o027, "workflow_dispatch", "v1.0.1", "tag")):
            with self.subTest(mask=oct(mask), event=event, ref=ref):
                repo = shutil.copytree(self.root, tmp / f"repo-{mask}")
                runner = tmp / f"runner-{mask}"
                metadata_fixture(repo, runner / "candidate-targets")
                executable = repo / "target" / target / "release/rust-paseo"
                executable.parent.mkdir(parents=True)
                executable.write_bytes(binary)
                output = tmp / f"outputs-{mask}"
                env = dict(self.env, **action_source(sha, event, ref, kind), ARCH=arch, target=target, TMPDIR=str(tmp),
                           GITHUB_ACTIONS="true", GITHUB_JOB="build", GITHUB_SHA=sha, RUNNER_TEMP=str(runner),
                           GITHUB_RUN_ID="321", GITHUB_RUN_ATTEMPT="2", GITHUB_OUTPUT=str(output))
                subprocess.run(["bash", "-euc", packaging], env=env, cwd=repo, check=True, capture_output=True,
                               timeout=20, umask=mask)
                folder = repo / "package"
                archive = folder / package(arch)
                with tarfile.open(archive, "r:gz") as bundle:
                    self.assertEqual({m.name: m.mode for m in bundle},
                                     {"rust-paseo": 0o755, "BUILD.txt": 0o644, "LICENSE": 0o644, "NOTICE": 0o644})
                    self.assertEqual(bundle.extractfile("rust-paseo").read(), binary)
                    self.assertEqual(bundle.extractfile("BUILD.txt").read(),
                                     f"Source commit: {sha}\nTarget: {target}\nRef: {ref}\n".encode())
                    for name in ("LICENSE", "NOTICE"):
                        self.assertEqual(bundle.extractfile(name).read(), (repo / name).read_bytes())
                receipt = folder / "build.json"
                self.assertEqual(read_record(receipt)["archive_sha256"], hashlib.sha256(archive.read_bytes()).hexdigest())
                self.assertEqual(output.read_text(), f"package_{arch}={hashlib.sha256(receipt.read_bytes()).hexdigest()}\n")

    def test_upload_requires_the_sealed_archive_and_build_receipt(self):
        # Interrupt the real digest and signing processes only in this disposable repo.
        with (self.root / "scripts/qualification/gate/sources.py").open("a") as module:
            module.write(r"""
if 'build-digests' in sys.argv:
    import atexit
    if 'GITHUB_OUTPUT' in os.environ: os._exit(8)
    if os.environ['SEAL_FAULT'] == 'missing_digests': os._exit(0)
    if os.environ['SEAL_FAULT'] == 'extra_line': atexit.register(print)
    if os.environ['SEAL_FAULT'] == 'before_digests':
        archive = next(Path('package').glob('*.tar.gz'))
        raw = archive.read_bytes()
        archive.write_bytes(raw[:4] + bytes([raw[4] ^ 1]) + raw[5:])
if 'seal' in sys.argv:
    import atexit, json
    fault = os.environ['SEAL_FAULT']
    if fault == 'early':
        os._exit(0)
    archive = next(Path('package').glob('*.tar.gz'))
    build = Path('package/build.json')
    pin = Path(os.environ['GITHUB_OUTPUT'])
    if fault == 'before_seal':
        raw = archive.read_bytes()
        archive.write_bytes(raw[:4] + bytes([raw[4] ^ 1]) + raw[5:])
    if fault == 'before_seal_metadata':
        path = Path(os.environ['RUNNER_TEMP']) / 'candidate-targets/sdk.json'
        data = json.loads(path.read_bytes())
        data['packages'][0]['targets'][0]['name'] = 'changed'
        path.write_text(json.dumps(data))
    def finish():
        if fault == 'archive': archive.write_bytes(b'changed')
        if fault == 'build': build.write_bytes(build.read_bytes() + b'\n')
        if fault == 'link': build.symlink_to(build.rename(Path.home() / 'previous'))
        if fault == 'extra': Path('package/.extra').touch()
        if fault == 'pin': pin.write_bytes(pin.read_bytes() + b'\n')
        if fault == 'failed': os._exit(7)
        if fault in ('repacked', 'attempt', 'metadata', 'duplicate', 'two_documents'):
            # Keep the receipt consistent with the changed files. Altering
            # gzip MTIME preserves every byte of the decompressed tar.
            data = json.loads(build.read_bytes())
            if fault == 'repacked':
                raw = archive.read_bytes()
                archive.write_bytes(raw[:4] + bytes([raw[4] ^ 1]) + raw[5:])
                data['archive_sha256'] = hashlib.sha256(archive.read_bytes()).hexdigest()
            if fault == 'attempt': data['run_attempt'] = '1'
            if fault == 'metadata': data['target_sha256']['sdk'] = 'f' * 64
            text = json.dumps(data, sort_keys=True, separators=(',', ':')) + '\n'
            if fault == 'duplicate': text = '{"archive_sha256":"private fixture",' + text[1:]
            if fault == 'two_documents': text = '{"archive_sha256":"private fixture"}\n' + text
            build.write_text(text)
            digest = hashlib.sha256(build.read_bytes()).hexdigest()
            pin.write_text(f"package_{os.environ['ARCH']}={digest}\n")
    atexit.register(finish)
""")
        packaging, arch, target, sha, tmp, binary = self.packaging_fixture()
        exe = self.root / "target" / target / "release/rust-paseo"
        exe.parent.mkdir(parents=True)
        exe.write_bytes(binary)
        runner = tmp / "runner temp"
        metadata_fixture(self.root, runner / "candidate-targets")
        env = dict(self.env, **action_source(sha), ARCH=arch, target=target, TMPDIR=str(tmp),
                   GITHUB_ACTIONS="true", GITHUB_JOB="build", GITHUB_SHA=sha, RUNNER_TEMP=str(runner),
                   GITHUB_RUN_ID="321", GITHUB_RUN_ATTEMPT="2")
        for fault in ("before_digests", "missing_digests", "extra_line", "early", "archive", "build", "link", "extra", "pin", "failed",
                      "repacked", "attempt", "metadata", "duplicate", "two_documents", "before_seal", "before_seal_metadata"):
            with self.subTest(fault=fault):
                out = tmp / f"output-{fault}"
                result = subprocess.run(["bash", "-euc", packaging], cwd=self.root, capture_output=True,
                                        env=dict(env, SEAL_FAULT=fault, GITHUB_OUTPUT=str(out)), timeout=20, text=True)
                self.assertEqual(result.returncode, 7 if fault == "failed" else 1, result.stderr)
                self.assertNotIn("private fixture", result.stdout + result.stderr)
                if fault in ("before_seal", "before_seal_metadata"):
                    self.assertIn("build record changed before sealing", result.stderr)
                    self.assertNotIn("sealed archive", result.stdout)
                elif fault != "failed":
                    self.assertIn("::error::Invalid sealed package", result.stderr)
                self.assertFalse(out.exists())
                if fault in ("before_digests", "before_seal", "before_seal_metadata"):
                    self.assertFalse((self.root / "package/build.json").exists())
            shutil.rmtree(self.root / "package")

    def test_dist_must_be_new_and_confined_to_the_final_check(self):
        path = self.root / "dist/SHA256SUMS"
        path.parent.mkdir()
        path.touch()
        with self.assertRaisesRegex(GateError, "checkout is not clean"):
            source_closure(self.root, downloaded=True)
        with self.assertRaisesRegex(GateError, "missing tracked sources"):
            source_closure(self.root, downloaded=True, staged=True)
        self.git("add", "dist")
        with self.assertRaisesRegex(GateError, "checkout is not clean"):
            source_closure(self.root, downloaded=True, staged=True)
        self.commit()
        with self.assertRaisesRegex(GateError, "dist must not be tracked"):
            source_closure(self.root, downloaded=True, staged=True)

    def test_downloads_must_be_untracked_and_confined_to_inputs(self):
        folder = self.root / "inputs"
        folder.mkdir()
        (folder / "build.json").write_text("{}")
        with self.assertRaisesRegex(GateError, "checkout is not clean"):
            source_closure(self.root)
        with self.assertRaisesRegex(GateError, "missing tracked sources"):
            source_closure(self.root, downloaded=True)
        for name in ("inputs-old/receipt", "new\n?? inputs/pin"):
            path = self.root / name
            path.parent.mkdir(exist_ok=True, parents=True)
            path.touch()
            with self.subTest(name=name), self.assertRaisesRegex(GateError, "checkout is not clean"):
                source_closure(self.root, downloaded=True)
            path.unlink()
        self.git("add", "inputs")
        with self.assertRaisesRegex(GateError, "checkout is not clean"):
            source_closure(self.root, downloaded=True)
        self.commit()
        with self.assertRaisesRegex(GateError, "must not be tracked"):
            source_closure(self.root, downloaded=True)
