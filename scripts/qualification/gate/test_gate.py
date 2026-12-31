"""Offline wiring tests. Fixture packages and reports never reach the release workspace."""
from __future__ import annotations

import ast
from copy import deepcopy
from dataclasses import replace
import hashlib
import io
import json
import os
from pathlib import Path
import platform
import re
import shutil
import struct
import subprocess
import sys
import tarfile
import tempfile
import unittest

from evidence import (ARCHES, ARTIFACTS, LOAD_CHECKS, LOAD_PROFILE, ROOT, SMOKE_CHECKS, SUITES, GateError, Run, canonical,
                      check_report_file, cli_scope_control, inspect_native, load_validator, package, pipeline, read_record,
                      seal_native, stage_release,
                      validate_downloads, warmup_control, write_record)
from sources import HISTORY, INVENTORY, RUNTIME, local_imports, source_graph
from wiring import GATE, load, source_steps, verify_layout

sys.path.insert(0, str(ROOT / "scripts/tests"))
from test_release_pipeline import make_elf


def metadata_fixture(root, directory):
    directory.mkdir(parents=True)
    for kind, name, source in (("rust", "lib", root / "crates/paseo-cli"), ("sdk", "client", root / "sdk/rust")):
        workspace = root if kind == "rust" else source
        target = dict(kind=["lib"], name=name, doctest=True, src_path=str(source / "src/lib.rs"))
        data = dict(version=1, workspace_root=str(workspace), workspace_members=[name], packages=[
            dict(id=name, name=name, manifest_path=str(source / "Cargo.toml"), targets=[target])])
        write_record(directory / f"{kind}.json", data)
    return directory


def native_sources(repo):
    for base in ("crates/paseo-cli", "sdk/rust"):
        for name in ("Cargo.toml", "src/lib.rs"):
            dest = repo / base / name
            dest.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(ROOT / base / name, dest)


def candidate_fixture(folder, arch, binary, build, *, changed=None, wrong_mode=None):
    # The generic pipeline fixture uses placeholder resource bytes. Candidates
    # carry this checkout's actual files, even in the offline signing tests.
    members = {"rust-paseo": binary, "BUILD.txt": build, "LICENSE": (ROOT / "LICENSE").read_bytes(),
               "NOTICE": (ROOT / "NOTICE").read_bytes()}
    with tarfile.open(folder / package(arch), "w:gz") as archive:
        for name, data in members.items():
            info = tarfile.TarInfo(name)
            info.size = len(data)
            info.mode = 0o755 if name == "rust-paseo" else 0o644
            if name == wrong_mode:
                info.mode &= 0o700
            if name == changed:
                data = bytes([data[0] ^ 1]) + data[1:]
            archive.addfile(info, io.BytesIO(data))


def admit(root, run, needs, *, publish):
    """Exercise the artifact and manifest logic only, without issuing any job output."""
    records, digest = validate_downloads(root, run, needs, publish=publish)
    stage_release(root, run, records, digest)
    return digest


def producer_needs(inputs):
    # Compute expected Actions outputs independently from actual fixture files.
    jobs = {job: {"result": "success", "outputs": {}} for job in ("build", "qualify")}
    for key in ARTIFACTS:
        job, name = ("build", "build.json") if key.startswith("package-") else ("qualify", "evidence.json")
        jobs[job]["outputs"][key.replace("-", "_")] = hashlib.sha256((inputs / key / name).read_bytes()).hexdigest()
    return jobs


def nonpassing_counts(total):
    # Keep the reviewed denominator and the sum valid, even for a false success claim.
    for outcome in ("failed", "skipped"):
        for ok in (False, True):
            yield {outcome: 1, "passed": total - 1, "ok": ok}


def action_source(sha, event="push", name="main", kind="branch"):
    ref = f"refs/{'heads' if kind == 'branch' else 'tags'}/{name}"
    return dict(GITHUB_EVENT_NAME=event, GITHUB_REF_TYPE=kind, GITHUB_REF_NAME=name, GITHUB_REF=ref,
                PUSH_DELETED="false" if event == "push" else "null",
                GITHUB_REPOSITORY="offline/fixture", GITHUB_WORKFLOW_SHA=sha,
                GITHUB_WORKFLOW_REF=f"offline/fixture/.github/workflows/candidate-release.yml@{ref}")


class WiringTests(unittest.TestCase):
    def test_candidate_source_and_stage(self):
        build = load()["jobs"]["build"]
        self.assertNotIn("if", build.keys(), "unsupported dispatches must fail instead of skipping build")
        guard = build["steps"][0]["run"]

        def start(source, expected):
            # The first step has no checkout or repository tools available.
            with tempfile.TemporaryDirectory() as empty:
                result = subprocess.run(["bash", "-c", guard], cwd=empty, text=True, capture_output=True,
                                        env=dict(source, PATH=os.defpath, GITHUB_RUN_ATTEMPT="2"), timeout=5)
            self.assertEqual(result.returncode, expected, result.stderr)
            if expected:
                self.assertIn("::error::", result.stderr)
                self.assertNotIn(source["GITHUB_REF"], result.stdout + result.stderr)

        sha = "a" * 40
        for event in ("push", "workflow_dispatch"):
            for name, kind in (("main", "branch"), ("v1.0.0", "tag")):
                run = Run(sha, "321", "2", name)
                source = action_source(run.sha, event, name, kind)
                with self.subTest(event=event, ref=name):
                    start(source, 0)
                    if event == "push":
                        for flag in ("true", "null", '"false"', ""):
                            start(dict(source, PUSH_DELETED=flag), 1)
                for stage, job in (("check-build", "build"), ("build-digests", "build"), ("seal", "build"),
                                   ("preflight", "qualify"), ("check-report", "qualify"),
                                   ("admit", "admit"), ("recheck", "publish"), ("check-assets", "publish")):
                    with self.subTest(event=event, ref=name, stage=stage):
                        run.check_source(stage, dict(source, GITHUB_JOB=job))
                        with self.assertRaisesRegex(GateError, "release job"):
                            run.check_source(stage, dict(source, GITHUB_JOB="ci"))
            for name, kind in (("topic", "branch"), ("Main", "branch"), ("v1", "branch"),
                               ("main", "tag"), ("V1", "tag"), ("v1/foo", "tag")):
                with self.subTest(event=event, ref=name):
                    source = action_source(sha, event, name, kind)
                    start(source, 1)
                    with self.assertRaisesRegex(GateError, "release ref"):
                        Run(sha, "321", "2", name).check_source("seal", dict(source, GITHUB_JOB="build"))
        start(action_source(sha, "workflow_run"), 1)

    def test_yaml_and_shell(self):
        doc = load()
        verify_layout(doc)
        self.assertEqual(list(source_steps(doc)), [
            ("audit", GATE + " verify-audit-sources"),
            *((suite, GATE + " verify-suite-sources --suite " + suite) for suite in ("full", "smoke", "load")),
            ("admit", GATE + " verify-clean-checkout"),
            ("publish", GATE + " verify-clean-checkout"),
        ])
        for job in doc["jobs"].values():
            for step in job["steps"]:
                if "run" in step:
                    script = step["run"].replace("${{ matrix.suite }}", "smoke")
                    subprocess.run(["bash", "-n"], input=script, text=True, check=True)
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "duplicate.yml"
            path.write_text("jobs:\n  publish: {}\n  publish: {}\n")
            with self.assertRaises(GateError):
                load(path)
            # An empty venv can still import the host parser via PYTHONPATH.
            # Even the correct version must come from the audit installation.
            env = {"HOME": tmp, "PATH": os.defpath}
            subprocess.run([sys.executable, "-m", "venv", "--without-pip", tmp], env=env, check=True)
            python = Path(tmp) / "bin/python3"
            env["PYTHONPATH"] = str(Path(sys.modules["yaml"].__file__).parents[1])
            subprocess.run([python, "-B", "-c", "import yaml"], env=env, check=True)
            result = subprocess.run([python, "-B", Path(__file__).with_name("verify.py"),
                                     "verify-layout", "--locked-yaml"], env=env, capture_output=True, text=True)
            self.assertEqual(result.returncode, 1, result.stderr)
            self.assertIn("expected locked PyYAML", result.stderr)

    def test_yaml_mutations(self):
        doc = load()
        qualify = doc["jobs"]["qualify"]["steps"][-2]["run"]
        admission = doc["jobs"]["admit"]["steps"][-1]["run"]
        build = doc["jobs"]["build"]["steps"]
        for label, mutate in {
            "skip unsupported dispatch": lambda d: d["jobs"]["build"].update({"if": "github.ref == 'refs/heads/main'"}),
            "missing event check": lambda d: d["jobs"]["build"]["steps"].pop(0),
            "checkout before event check": lambda d: d["jobs"]["build"]["steps"].insert(
                1, d["jobs"]["build"]["steps"].pop(0)),
            "ignore bad event": lambda d: d["jobs"]["build"]["steps"][0].update(
                run=build[0]["run"].replace("exit 1", "exit 0")),
            "no wiring tests": lambda d: d["jobs"]["build"]["steps"].pop(2),
            "install before checking inputs": lambda d: d["jobs"]["build"]["steps"][2].update(
                run=build[2]["run"].replace("verify-audit-sources", "verify-layout")),
            "trust audit exit without its receipt": lambda d: d["jobs"]["build"]["steps"][2].update(
                run=build[2]["run"].replace('cmp -s "$source_receipt" -', 'true')),
            "use host pip configuration": lambda d: d["jobs"]["build"]["steps"][2].update(
                run=build[2]["run"].replace("--isolated ", "")),
            "inherit Python modules": lambda d: d["env"].pop("PYTHONPATH", None),
            "inherit Python home": lambda d: d["env"].pop("PYTHONHOME", None),
            "enable user packages": lambda d: d["env"].pop("PYTHONNOUSERSITE", None),
            "unchecked audit parser": lambda d: d["jobs"]["build"]["steps"][2].update(
                run=build[2]["run"].replace(" --locked-yaml", "")),
            "unchecked full parser": lambda d: d["jobs"]["qualify"]["steps"][-2].update(
                run=qualify.replace(" --locked-yaml", "")),
            "use local full wheels": lambda d: d["jobs"]["qualify"]["steps"][-2].update(
                run=qualify.replace("https://pypi.org/simple", "file:///wheels")),
            "parse only": lambda d: d["jobs"]["build"]["steps"][2].update(
                run=build[2]["run"].replace("verify --locked-yaml", "verify-layout --locked-yaml")),
            "skip source replay": lambda d: d["jobs"]["build"]["steps"][2].update(
                run=build[2]["run"].replace("verify --locked-yaml", "verify-workflow --locked-yaml")),
            "skip wiring tests": lambda d: d["jobs"]["build"]["steps"][2].update(
                run=build[2]["run"].replace("verify --locked-yaml", "verify-source-steps --locked-yaml")),
            "dirty build": lambda d: d["jobs"]["build"]["steps"][-2].update(
                run=build[-2]["run"].replace('check-build --arch "$ARCH"', "verify-layout")),
            "swapped SDK": lambda d: d["jobs"]["build"]["steps"][-2].update(
                run=build[-2]["run"].replace('sdk/rust/Cargo.toml', 'Cargo.toml')),
            "missing target pins": lambda d: d["jobs"]["build"]["steps"][-2].update(
                run=build[-2]["run"].replace('--metadata "$RUNNER_TEMP/candidate-targets"', '')),
            "wrong resource mode": lambda d: d["jobs"]["build"]["steps"][-2].update(
                run=build[-2]["run"].replace("install -m 0644", "install -m 0600")),
            "early build output": lambda d: d["jobs"]["build"]["steps"][-2].update(
                run=build[-2]["run"].replace('GITHUB_OUTPUT="$stage/receipt" ', '')),
            "unchecked build receipt": lambda d: d["jobs"]["build"]["steps"][-2].update(
                run=build[-2]["run"].replace('cmp -s "$stage/receipt"', 'true')),
            "unchecked original archive": lambda d: d["jobs"]["build"]["steps"][-2].update(
                run=build[-2]["run"].replace('"${before%% *}" == "$packed"', 'true')),
            "missing pre-seal digests": lambda d: d["jobs"]["build"]["steps"][-2].update(
                run=build[-2]["run"].replace("build-digests", "check-build")),
            "seal against archive instead of record": lambda d: d["jobs"]["build"]["steps"][-2].update(
                run=build[-2]["run"].replace('${before#* }', '$packed')),
            "unchecked archive": lambda d: d["jobs"]["build"]["steps"][-2].update(
                run=build[-2]["run"].replace('"$digest $pin"', '"$before"')),
            "trigger": lambda d: d["on"]["push"]["paths"].remove("scripts/**"),
            "full Node version trigger": lambda d: d["on"]["push"]["paths"].remove("scripts/qualification/full/.node-version"),
            "Rust sources outside crates": lambda d: d["on"]["push"]["paths"].remove("**/*.rs"),
            "excluded JS driver": lambda d: d["on"]["push"]["paths"].append("!scripts/product_cases/common/schedule.mjs"),
            "gate contract": lambda d: d["on"]["push"]["paths"].remove("docs/prd/rp-13a-release-gate.md"),
            "regression sources": lambda d: d["on"]["push"]["paths"].remove("docs/prd/bug-*.md"),
            "checkout rules": lambda d: d["on"]["push"]["paths"].remove(".gitignore"),
            "checkout attributes": lambda d: d["on"]["push"]["paths"].remove(".gitattributes"),
            "missing withdrawal": lambda d: d["jobs"].pop("withdraw"),
            "withdrawal writes contents": lambda d: d["jobs"]["withdraw"]["permissions"].update(contents="write"),
            "withdrawal changes batch": lambda d: d["jobs"]["withdraw"]["steps"][0].update(run="true"),
            "withdrawal may authorize": lambda d: d["jobs"]["publish"]["needs"].append("withdraw"),
            "extra writer": lambda d: d["jobs"]["build"].update(permissions={"actions": "write"}),
            "ignore": lambda d: d["jobs"]["qualify"]["steps"][-2].update({"continue-on-error": "true"}),
            "always": lambda d: d["jobs"]["publish"].update({"if": "always()"}),
            "alternate": lambda d: d["jobs"]["publish"].update(needs=["ci"]),
            "rerun": lambda d: d["env"].update(BATCH="candidate-${{ github.run_id }}"),
            "missing deletion flag": lambda d: d["env"].pop("PUSH_DELETED"),
            "fixed deletion flag": lambda d: d["env"].update(PUSH_DELETED="false"),
            "mixed": lambda d: d["jobs"]["publish"]["steps"][2]["with"].update(pattern="*"),
            "no gate": lambda d: d["jobs"]["admit"]["steps"][-1].update(run="true"),
            "early admission output": lambda d: d["jobs"]["admit"]["steps"][-1].update(
                run=admission.replace('GITHUB_OUTPUT="$receipt" ', '')),
            "unchecked admission receipt": lambda d: d["jobs"]["admit"]["steps"][-1].update(
                run=admission.replace('cmp -s "$receipt"', 'true')),
            "unchecked admission records": lambda d: d["jobs"]["admit"]["steps"][-1].update(
                run=admission.replace('--admission-receipt', '--asset-digest')),
            "publish without admission output": lambda d: d["jobs"]["publish"].update(
                {"if": d["jobs"]["publish"]["if"].replace("needs.admit.outputs.evidence != '' && ", "")}),
            "unrelated suite": lambda d: d["jobs"]["qualify"]["steps"][1].update(
                run=d["jobs"]["admit"]["steps"][1]["run"]),
            "fixed suite": lambda d: d["jobs"]["qualify"]["steps"][1].update(
                run=d["jobs"]["qualify"]["steps"][1]["run"].replace("${{ matrix.suite }}", "smoke")),
            "partial admission": lambda d: d["jobs"]["admit"]["steps"][1].update(
                run=d["jobs"]["qualify"]["steps"][1]["run"]),
            "partial recheck": lambda d: d["jobs"]["publish"]["steps"][1].update(
                run=d["jobs"]["qualify"]["steps"][1]["run"]),
            "dirty workspace": lambda d: d["jobs"]["qualify"]["steps"][2]["with"].update(path="package"),
            "no build pins": lambda d: d["jobs"]["qualify"]["steps"][-2]["env"].pop("GATE_NEEDS"),
            "skip suite": lambda d: d["jobs"]["qualify"]["steps"][-2].update({"if": "false"}),
            "missing full node": lambda d: d["jobs"]["qualify"]["steps"].pop(-4),
            "ignore installed node": lambda d: d["jobs"]["qualify"]["steps"][-2].update(
                run=qualify.replace("node --version", "echo v26.13.1")),
            "allow wrong node": lambda d: d["jobs"]["qualify"]["steps"][-2].update(
                run=qualify.replace("exit 1", "true")),
            "unrelated node file": lambda d: d["jobs"]["qualify"]["steps"][-4]["with"].update(
                {"node-version-file": ".node-version"}),
            "override full node": lambda d: d["jobs"]["qualify"]["steps"][-4]["with"].update({"node-version": "22"}),
            "overwrite full node": lambda d: d["jobs"]["qualify"]["steps"][-3].pop("if"),
            "omit full node": lambda d: d["jobs"]["qualify"]["steps"][-4].update({"if": "matrix.suite != 'full'"}),
            "other preflight": lambda d: d["jobs"]["qualify"]["steps"][-2].update(
                run=qualify.replace('--report "$tmp/report.json"', '--report "$tmp/old.json"', 1)),
            "no legacy install": lambda d: d["jobs"]["qualify"]["steps"][-2].update(
                run=qualify.replace("oracle legacy", "oracle")),
            "missing shell": lambda d: d["jobs"]["qualify"]["steps"][-2].update(
                run=qualify.replace("fish zsh", "fish")),
            "missing Python environment": lambda d: d["jobs"]["qualify"]["steps"][-2].update(
                run=qualify.replace("export PATH=", "unused=")),
            "private mirror": lambda d: d["jobs"]["qualify"]["steps"][-2]["env"].update(PRODUCT_CASES_ORACLE="mirror"),
            "ignored failure": lambda d: d["jobs"]["qualify"]["steps"][-2].update(run="exit 0"),
            "rebuild": lambda d: d["jobs"]["publish"]["steps"].insert(-1, {"run": "cargo build"}),
            "early publish": lambda d: d["jobs"]["publish"]["steps"].reverse(),
            "wrong target": lambda d: d["jobs"]["build"]["strategy"]["matrix"]["include"][0].update(os="ubuntu-24.04-arm"),
        }.items():
            with self.subTest(label), self.assertRaises(GateError):
                candidate = deepcopy(doc)
                mutate(candidate)
                verify_layout(candidate)
        for job, count in (("build", 2), ("qualify", 6)):
            for index in range(count):
                with self.subTest(job=job, index=index), self.assertRaises(GateError):
                    candidate = deepcopy(doc)
                    candidate["jobs"][job]["strategy"]["matrix"]["include"].pop(index)
                    verify_layout(candidate)

    def test_push_covers_new_script_roots(self):
        from fnmatch import fnmatchcase
        doc = load()
        paths = doc["on"]["push"]["paths"]
        for suffix in "py pyw js ts mjs cjs mts cts jsx tsx sh bash fish zsh".split() + [None]:
            name = "qa/" + ("probe." + suffix if suffix else "_rust-paseo")
            with self.subTest(name=name):
                matches = [p for p in paths if fnmatchcase(name, p)]
                self.assertTrue(matches)
                if suffix:
                    self.assertTrue(any(fnmatchcase("qa/probe." + suffix.upper(), p) for p in matches))
                candidate = deepcopy(doc)
                candidate["on"]["push"]["paths"] = [p for p in paths if p not in matches]
                with self.assertRaisesRegex(GateError, "candidate input paths"):
                    verify_layout(candidate)

    def test_transitive_sources(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "entry.py").write_text("from helper import check\n")
            (root / "helper.py").write_text("import nested\n")
            (root / "nested.py").write_text("import os\ndriver = HERE / 'driver.mjs'\n")
            (root / "driver.mjs").write_text("export {};\n")
            (root / "verify.py").write_text("import local_only_builder\n")
            graph = {"entry.py", "helper.py", "nested.py", "driver.mjs"}
            with self.assertRaisesRegex(GateError, "driver.mjs"):
                source_graph(root, graph - {"driver.mjs"}, {"entry.py"})
            self.assertEqual(source_graph(root, graph | {"verify.py"}, {"entry.py"}), graph)
            with self.assertRaisesRegex(GateError, "nested"):
                source_graph(root, graph - {"nested.py"}, {"entry.py"})
            (root / "nested.py").unlink()
            (root / "nested.py").symlink_to("helper.py")
            with self.assertRaisesRegex(GateError, "linked source"):
                source_graph(root, graph, {"entry.py"})

    def test_untracked_dependencies_and_local_identity(self):
        for source in ("import scripts.missing", "from .broken import check", "from checks import test"):
            with self.subTest(source), self.assertRaises(GateError):
                list(local_imports(Path("scripts/qualification/load/run.py"), ast.parse(source), set()))
        with self.assertRaises(GateError):
            Run("a" * 40, "local-321", "1", "main")
        with tempfile.TemporaryDirectory() as home:
            for command in ("admit", "recheck"):
                result = subprocess.run([sys.executable, "-B", Path(__file__).with_name("verify.py"), command],
                                        env={"HOME": home, "PATH": os.defpath}, cwd=ROOT, capture_output=True)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(b"requires GitHub Actions", result.stderr)


INTEROP_ENTRY = "tests/e2e_node_compat.mjs"
INTEROP_VARIANTS = [{"id": mode, "proof": "interop", "args": args} for mode, args in (
    ("default", []), ("daemon", ["--daemon-smoke", "{daemon}"]), ("differential", ["--oracle", "--rust-cli", "{cli}"]))]
INTEROP_FILES = {
    INTEROP_ENTRY: """check(report, 'client.live', run);
export function cliVectors(sandbox) {
    ['status', ['status']],
}
check(report, `${prefix}.${id}`, run);
check(report, 'reference.packages', run);
check(report, 'reference.packages', run);
check(report, 'reference.packages', run);
check(report, 'rust-binaries.available', run);
""",
    "tests/node_compat/integration.mjs": """check(report, `${prefix}.start`, run);
export async function exerciseLiveCli() { check(report, `${prefix}.stop`, run); }
""",
    "tests/node_compat/daemon.mjs": "check(report, 'daemon.live', run);",
    "tests/node_compat/relay.mjs": "check(report, 'relay.live', run);",
    "tests/fixtures/node_compat/cli-golden.json": '{"baselineVersion":"0.18.2","vectors":[{"id":"status"}]}',
}
ORACLE = ["reference.packages", "client.live", "node-cli.status"]
DIFFERENTIAL = ORACLE + ["rust-cli.status"]
INTEROP_IDS = {
    "oracle": ORACLE, "differential": DIFFERENTIAL, "daemon": ["reference.packages", "daemon.live"],
    "default": DIFFERENTIAL + ["rust-binaries.available", "node-sdk-to-rust.start",
                               "node-cli-to-rust.stop", "rust-cli-to-node.stop", "relay.live"],
}
INTEROP_PINS = {mode: [len(ids), hashlib.sha256(json.dumps(sorted(ids)).encode()).hexdigest()]
                for mode, ids in INTEROP_IDS.items()}


class GateFixture(unittest.TestCase):
    extra_sources = {}
    unit_sources = {"test.py": "class Demo:\n    def test_unit(self): pass\n",
                    "test.mjs": "test('test', () => {});\n", **INTEROP_FILES}
    inventory = {"ignored": {"lib.rs#driver": "manual benchmark"},
                 "interop_checks": INTEROP_PINS,
                 "owners": {"lib.rs#driver": ["rust:lib:lib:lib#driver", "manual"]},
                 "groups": {"python": {"test.py": [1, hashlib.sha256(b'["Demo.test_unit"]').hexdigest()]},
                            "node": {"test.mjs": [1, hashlib.sha256(b'["test"]').hexdigest()]},
                            "scenarios": {"driver.py": [{"id": "default", "proof": "ok=true"}],
                                          INTEROP_ENTRY: INTEROP_VARIANTS}}}

    @classmethod
    def setUpClass(cls):
        tmp = tempfile.TemporaryDirectory(prefix="candidate-gate-test-")
        cls.addClassCleanup(tmp.cleanup)
        cls.base = Path(tmp.name)
        # No remote, credentials or publishing helper in the CLI sandbox.
        cls.repo = cls.base / "cli"
        cls.repo.mkdir()
        cls.env = {"HOME": str(cls.base), "PATH": os.defpath}
        native_sources(cls.repo)
        cls.metadata = metadata_fixture(cls.repo, cls.base / "metadata")
        cls.local_metadata = metadata_fixture(ROOT, cls.base / "local-metadata")
        for rel in RUNTIME:
            (cls.repo / rel).parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(ROOT / rel, cls.repo / rel)
        for rel, contents in (cls.unit_sources | cls.extra_sources).items():
            (cls.repo / rel).parent.mkdir(parents=True, exist_ok=True)
            (cls.repo / rel).write_text(contents)
        (cls.repo / INVENTORY).parent.mkdir(parents=True, exist_ok=True)
        write_record(cls.repo / INVENTORY, cls.inventory)
        (cls.repo / HISTORY).parent.mkdir(parents=True, exist_ok=True)
        write_record(cls.repo / HISTORY, dict(versions=["0.21.0", "0.18.2"],
                     sources_sha256={"bug-20261216-047d08.md": "a" * 64},
                     regressions=[["20261216-047d08", "agents", "inspect", "recover"]]))

        def git(*args):
            return subprocess.check_output(["git", *args], cwd=cls.repo, env=cls.env, text=True).strip()

        git("init", "-q")
        git("add", "-A")
        git("-c", "user.name=Fixture", "-c", "user.email=fixture@example.invalid", "commit", "-qm", "offline gate fixture")
        cls.batch = Run(git("rev-parse", "HEAD"), "321", "2", "main")
        cls.native = platform.machine()
        cls.binary = make_elf(cls.base / "fixture", "test-only")
        cls.fixture = cls.base / "fixture-inputs"
        cls.fixture.mkdir()
        cls.pins = {}
        empty = {k: [hashlib.sha256(s.encode()).hexdigest()] for k, s in
                 (("rust", "rust:doc:lib"), ("sdk", "sdk:doc:client"))}
        native = {k: [hashlib.sha256(s.encode()).hexdigest()] for k, s in
                  (("rust", "rust:lib:lib:lib"), ("sdk", "sdk:client:lib:client"))}
        targets = {k: hashlib.sha256(canonical(sorted(native[k] + empty[k])).encode()).hexdigest() for k in native}
        # Use the public pipeline's ELF fixture method. Only the host executable
        # is run; the other ELF header is for offline architecture validation.
        for arch in ARCHES:
            directory = cls.fixture / f"package-{arch}"
            directory.mkdir()
            data = bytearray(cls.binary)
            struct.pack_into("<H", data, 18, pipeline().TARGETS[arch]["machine"])
            build = f"Source commit: {cls.batch.sha}\nTarget: {arch}-unknown-linux-gnu\nRef: main\n".encode()
            candidate_fixture(directory, arch, bytes(data), build)
            identity = cls.batch.identity(arch, directory / package(arch))
            if arch == cls.native:
                expected = canonical(dict(identity, target_sha256=targets)) + "\n"
                pin = hashlib.sha256(expected.encode()).hexdigest()
                cls.pins[directory.name] = seal_native(directory, arch, cls.batch, cls.local_metadata, pin)
                inspect_native(directory, arch, cls.batch, cls.pins)
            else:
                cls.pins[directory.name] = write_record(directory / "build.json", dict(identity, target_sha256=targets))
            for suite in SUITES:
                cell = cls.fixture / f"checks-{arch}-{suite}"
                cell.mkdir()
                raw = cls.base / f"raw-{arch}-{suite}.json"
                result = dict(identity, suite=suite, total=2, passed=2, failed=0, skipped=0, ok=True)
                if suite == "load":
                    # Isolated admission input only. No real benchmark or passing
                    # raw load report can be produced by this wiring fixture.
                    result.update(total=len(LOAD_CHECKS), passed=len(LOAD_CHECKS))
                    raw_digest = write_record(raw, dict(result, fixture=True))
                    write_record(cell / "evidence.json", dict(result, report_sha256=raw_digest))
                    continue
                if suite == "smoke":
                    result.update(source="archive", sdk="0.21.0", sandbox_removed=True,
                                  binary_sha256=hashlib.sha256(data).hexdigest(),
                                  total=len(SMOKE_CHECKS), passed=len(SMOKE_CHECKS),
                                  checks=[{"name": n, "status": "passed"} for n in SMOKE_CHECKS])
                if suite == "full":
                    # Script and catalog IDs are shared. Native case IDs may vary.
                    names = {"python:test.py": "Demo.test_unit", "node:test.mjs": "test", "scenario:driver.py:default": "default",
                             "product:0.21.0": "rp13b.agents.history.bug-20261216-047d08.recover.v021.r1",
                             "product:0.18.2": "rp13b.agents.history.bug-20261216-047d08.recover.v0182.r1",
                             "rust:lib:lib:lib": arch, "sdk:client:lib:client": arch}
                    count = len(names) + sum(len(INTEROP_IDS[v["id"]]) for v in INTEROP_VARIANTS)
                    result.update(total=count, passed=count)
                write_record(raw, dict(result, run_attempt=2, ignored_payload="not for upload"))
                if suite == "full":
                    # Transport fixture only. The raw signer has separate tests
                    # with a full plan and a report in C's on-disk format.
                    def sha(text):
                        return hashlib.sha256(text.encode()).hexdigest()

                    ledger = {sha(shard): [sha(shard + "#" + name)] for shard, name in names.items()}
                    for variant in INTEROP_VARIANTS:
                        mode = variant["id"]
                        shard = f"scenario:{INTEROP_ENTRY}:{mode}"
                        ledger[sha(shard)] = sorted(sha(shard + "#" + name) for name in INTEROP_IDS[mode])
                    write_record(cell / "evidence.json", dict(result, passed_by_shard=ledger,
                                 inventory_sha256=sha(json.dumps(cls.inventory, sort_keys=True)),
                                 native_shards=native, empty_targets=empty,
                                 report_sha256=hashlib.sha256(raw.read_bytes()).hexdigest()))
                    continue
                check_report_file(directory, arch, cls.batch, suite, raw, cell / "evidence.json", cls.pins)
        cls.needs = producer_needs(cls.fixture)

    def publisher(self, digest):
        return {**self.needs, "admit": {"result": "success", "outputs": {"evidence": digest}}}

    def downloads(self, root):
        # Admission checks the tracked source set independently of the files on disk.
        shutil.copytree(self.repo, root, dirs_exist_ok=True)
        return shutil.copytree(self.fixture, root / "inputs")

    def setUp(self):
        tmp = tempfile.TemporaryDirectory(dir=self.base)
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.inputs = self.downloads(self.root)

    def assert_qualification_refused(self, arch, reason):
        folder = self.root / "qualification.refused"
        folder.mkdir()
        shutil.copytree(self.inputs / f"package-{arch}", self.root / "candidate-input")
        output = self.root / "outputs"
        env = dict(self.env, **action_source(self.batch.sha), GITHUB_ACTIONS="true", GITHUB_JOB="qualify",
                   GITHUB_SHA=self.batch.sha, GITHUB_RUN_ID=self.batch.run_id, GITHUB_RUN_ATTEMPT=self.batch.run_attempt,
                   RUNNER_TEMP=str(self.root), GITHUB_OUTPUT=str(output), GATE_NEEDS=json.dumps({"build": self.needs["build"]}))
        for stage in ("preflight", "check-report"):
            if stage == "check-report":
                # Give the signer matching inputs even though preflight failed.
                shutil.copyfile(self.base / f"raw-{arch}-smoke.json", folder / "report.json")
                write_record(folder / "preflight.json", {"suite": "smoke", "folder": folder.name,
                             "build_sha256": self.pins[f"package-{arch}"]})
            result = subprocess.run([sys.executable, "-B", "scripts/qualification/gate/verify.py", stage,
                                     "--arch", arch, "--suite", "smoke", "--report", folder / "report.json"],
                                    cwd=self.repo, env=env, capture_output=True, timeout=15)
            self.assertEqual(result.returncode, 1, result.stderr)
            self.assertIn(reason, result.stderr)
            self.assertFalse((self.root / "evidence.json").exists())
            self.assertFalse(output.exists())


class MissingRunnerTests(GateFixture):
    def test_missing_runner_blocks_direct_preflight_and_signing(self):
        self.assert_qualification_refused(self.native, b"scripts/qualification/smoke/run.py")


class IgnoredUnitTests(GateFixture):
    extra_sources = {".gitignore": "/test.py\n"}

    def test_receipts_cannot_use_an_ignored_unit_before_the_source_audit(self):
        subprocess.run(["git", "check-ignore", "-q", "test.py"], cwd=self.root, env=self.env, check=True)
        records = {key: read_record(self.inputs / key / ("build.json" if key.startswith("package-") else "evidence.json"))
                   for key in ARTIFACTS}
        jobs = self.publisher(hashlib.sha256(canonical(records).encode()).hexdigest())
        output = self.base / "outputs"
        for contents in (self.unit_sources["test.py"].encode(), b"\xff"):
            (self.root / "test.py").write_bytes(contents)
            for stage in ("admit", "recheck", "check-assets"):
                job, needs = ("admit", self.needs) if stage == "admit" else ("publish", jobs)
                env = dict(self.env, **action_source(self.batch.sha), GITHUB_ACTIONS="true", GITHUB_JOB=job,
                           GITHUB_SHA=self.batch.sha, GITHUB_RUN_ID=self.batch.run_id, PUBLISH_STATE="enabled",
                           GITHUB_RUN_ATTEMPT=self.batch.run_attempt, GITHUB_OUTPUT=str(output), GATE_NEEDS=json.dumps(needs))
                args = ["--out", output] if stage == "check-assets" else []
                result = subprocess.run([sys.executable, "-B", "scripts/qualification/gate/verify.py", stage, *args],
                                        cwd=self.root, env=env, text=True, capture_output=True, timeout=15)
                with self.subTest(stage=stage, invalid=contents == b"\xff"):
                    self.assertEqual(result.returncode, 1, result.stderr)
                    self.assertIn("missing unit sources: test.py", result.stderr)
                    self.assertFalse(output.exists())
                    self.assertFalse((self.root / "dist").exists())


# Only in disposable Git repositories. The same process can return a
# matching report and still exit with failure or cancellation.
SMOKE_PROCESS = '''import os, sys
from pathlib import Path
if any(key in os.environ for key in ("GITHUB_OUTPUT", "GITHUB_ENV", "GITHUB_PATH", "GITHUB_STEP_SUMMARY",
                                     "GITHUB_STATE", "GATE_NEEDS", "GATE_PREFLIGHT_SHA256",
                                     "PASEO_QUALIFICATION_NODE_MODULES")):
    sys.exit(99)
print("private fixture stdout")
print("private fixture stderr", file=sys.stderr)
raw = Path(sys.argv[sys.argv.index("--out") + 1])
if os.environ.get("ALTER_PREFLIGHT"):
    with raw.with_name("preflight.json").open("a") as stream:
        stream.write(" ")
if os.environ.get("DIRTY_TREE"):
    Path("unexpected-output").touch()
if os.environ.get("REMOVE_DIAGNOSTIC"):
    Path("scripts/qualification/gate/failure.py").unlink()
if os.environ["FIXTURE"] != "missing":
    raw.write_bytes(Path(os.environ["FIXTURE"]).read_bytes())
sys.exit(int(os.environ["STATUS"]))
'''


class SmokeFixture(GateFixture):
    extra_sources = {"scripts/qualification/smoke/run.py": SMOKE_PROCESS}


class EvidenceTests(SmokeFixture):
    def test_seal_requires_build_ref_for_this_run(self):
        arch = self.native
        output = self.root / "outputs"
        folder = self.repo / "package"
        folder.mkdir()
        self.addCleanup(shutil.rmtree, folder)
        prefix = f"Source commit: {self.batch.sha}\nTarget: {arch}-unknown-linux-gnu\n"
        for event, name, kind in (("push", "main", "branch"), ("workflow_dispatch", "v1.0.0", "tag")):
            env = dict(self.env, **action_source(self.batch.sha, event, name, kind), GITHUB_ACTIONS="true",
                       GITHUB_JOB="build", GITHUB_SHA=self.batch.sha, GITHUB_RUN_ID=self.batch.run_id,
                       GITHUB_RUN_ATTEMPT=self.batch.run_attempt, GITHUB_OUTPUT=str(output))
            for suffix in ("", "Ref: local-verification\n", "Ref: v1.0.1\n", f"Ref: {name}"):
                with self.subTest(event=event, suffix=suffix):
                    candidate_fixture(folder, arch, self.binary, (prefix + suffix).encode())
                    result = subprocess.run([sys.executable, "-B", "scripts/qualification/gate/verify.py",
                                             "seal", "--arch", arch, "--metadata", self.metadata,
                                             "--build-sha256", self.pins[f"package-{arch}"]],
                                            cwd=self.repo, env=env,
                                            capture_output=True, timeout=15)
                    self.assertEqual(result.returncode, 1, result.stderr)
                    self.assertIn(b"invalid candidate BUILD.txt", result.stderr)
                    self.assertFalse((folder / "build.json").exists())
                    self.assertFalse(output.exists())

    def test_foreign_runner_cannot_issue_even_with_matching_package_and_report(self):
        arch = next(a for a in ARCHES if a != self.native)
        self.assert_qualification_refused(arch, b"non-native package runner")

    def test_isolated_gate_commands(self):
        # Only the two reviewed read-only scripts run in the disposable repo.
        # No publish helper, token or remote is available there.
        self.repo = shutil.copytree(self.repo, self.root / "checkout")
        self.metadata = metadata_fixture(self.repo, self.root / "metadata")
        doc = load()
        verify_layout(doc)
        scripts = {"admit": doc["jobs"]["admit"]["steps"][-1]["run"],
                   "recheck": doc["jobs"]["publish"]["steps"][-2]["run"]}
        output = self.root / "outputs"
        env = dict(self.env, **action_source(self.batch.sha), GITHUB_ACTIONS="true", GITHUB_SHA=self.batch.sha,
                   GITHUB_RUN_ID=self.batch.run_id, GITHUB_RUN_ATTEMPT=self.batch.run_attempt,
                   RUNNER_TEMP=str(self.root), GITHUB_OUTPUT=str(output), GATE_NEEDS=json.dumps({"build": self.needs["build"]}))

        def gate(*argv, error=None, **extra):
            job = {"build-digests": "build", "seal": "build", "preflight": "qualify", "check-report": "qualify",
                   "admit": "admit", "recheck": "publish"}[argv[0]]
            command = (["bash", "-e", "-c", scripts[argv[0]]] if argv[0] in scripts else
                       [sys.executable, "-B", "scripts/qualification/gate/verify.py", *argv])
            result = subprocess.run(command,
                                    cwd=self.repo, env=dict(env, GITHUB_JOB=job) | extra,
                                    text=True, capture_output=True, timeout=20)
            self.assertEqual(result.returncode, int(error is not None), result.stderr)
            if error:
                self.assertIn(error, result.stderr)
            return result.stdout

        arch = self.native
        folder = self.repo / "package"
        folder.mkdir()
        shutil.copyfile(self.inputs / f"package-{arch}" / package(arch), folder / package(arch))
        build_key = f"package_{arch}"
        build_pin = self.needs["build"]["outputs"][build_key]
        build_args = ("--arch", arch, "--metadata", self.metadata)
        seal = ("seal", *build_args, "--build-sha256", build_pin)
        gate(*seal, GITHUB_EVENT_NAME="pull_request", error="release event")
        gate(*seal, GITHUB_REF="refs/heads/other", error="release ref")
        gate(*seal, GITHUB_REPOSITORY="other/repo", error="candidate workflow")
        gate(*seal, GITHUB_WORKFLOW_REF=env["GITHUB_WORKFLOW_REF"].replace("candidate-release", "ci"),
             error="candidate workflow")
        gate(*seal, GITHUB_WORKFLOW_SHA="b" * 40, error="candidate workflow")
        tag = action_source(self.batch.sha, "workflow_dispatch", "v1.0.0", "tag")
        gate(*seal, **tag, error="BUILD.txt")
        helper = self.repo / "scripts/release/deploy.py"
        original = helper.read_bytes()
        try:
            helper.write_bytes(original + b"\n# dirty build\n")
            gate(*seal, error="only a new untracked archive")
        finally:
            helper.write_bytes(original)
        extra = self.repo / "other-build-output"
        extra.touch()
        gate(*seal, error="only a new untracked archive")
        extra.unlink()
        archive_pin = hashlib.sha256((folder / package(arch)).read_bytes()).hexdigest()
        digests = ("build-digests", *build_args)
        gate(*digests, GITHUB_SHA="b" * 40, error="checkout does not match GitHub SHA")
        self.assertEqual(gate(*digests), f"{archive_pin} {build_pin}\n")
        for wrong in ("", archive_pin, build_pin + "\n", "0" * 64):
            with self.subTest(pin=wrong):
                gate(*seal[:-1], wrong, error="build record changed before sealing")
                self.assertFalse(output.exists())
                self.assertFalse((folder / "build.json").exists())
        self.assertFalse(output.exists())
        self.assertFalse((folder / "build.json").exists())
        gate(*seal)
        self.assertEqual(output.read_text(), f"{build_key}={build_pin}\n")
        output.unlink()
        raw = self.root / "qualification.smoke/report.json"
        raw.parent.mkdir()
        args = ("--arch", arch, "--suite", "smoke", "--report", raw)
        preflight = ("preflight", *args)
        check = ("check-report", *args)
        gate(*preflight, RUNNER_TEMP=str(self.repo), error="outside the checkout")
        gate(*preflight, error="checkout is not clean")
        folder.rename(self.root / "candidate-input")
        shutil.copyfile(self.base / f"raw-{arch}-smoke.json", raw)
        gate(*check, error="preflight.json")
        gate(*preflight, error="unexpected artifacts")
        raw.unlink()
        wrong_build = {"build": deepcopy(self.needs["build"])}
        wrong_build["build"]["outputs"][build_key] = "0" * 64
        gate(*preflight, GATE_NEEDS=json.dumps(wrong_build), error="differs from build output")
        gate(*preflight, **tag, error="BUILD.txt")
        self.assertFalse((raw.parent / "preflight.json").exists())
        gate(*preflight)
        shutil.copyfile(self.base / f"raw-{arch}-smoke.json", raw)
        gate(*check[:-1], self.base / f"raw-{arch}-smoke.json", error="private qualification report")
        copied = self.root / "qualification.copy"
        shutil.copytree(raw.parent, copied)
        gate(*check[:-1], copied / raw.name, error="does not match native preflight")
        gate("check-report", "--arch", arch, "--suite", "load", "--report", raw, error="load/run.py")
        marker = raw.parent / "preflight.json"
        receipt = marker.read_bytes()
        gate(*check, error="missing or changed native preflight digest")
        env["GATE_PREFLIGHT_SHA256"] = hashlib.sha256(receipt).hexdigest()
        marker.write_bytes(receipt + b" ")
        gate(*check, error="missing or changed native preflight digest")
        marker.write_text(json.dumps(dict(read_record(marker), suite="load")))
        gate(*check, error="does not match native preflight")
        marker.write_bytes(receipt)
        dirty = self.repo / "unexpected-suite-output"
        dirty.touch()
        gate(*check, error="checkout is not clean")
        dirty.unlink()
        gate(*check, GITHUB_RUN_ATTEMPT="3", error="wrong build receipt")
        gate(*check, **tag, error="BUILD.txt")
        gate(*check, GITHUB_SHA="0" * 40, error="checkout does not match")
        self.assertFalse((self.root / "evidence.json").exists())
        gate(*check, GATE_NEEDS=json.dumps(wrong_build), error="does not match native preflight")
        fake = self.root / "qualification.full/report.json"
        fake.parent.mkdir()
        gate("preflight", "--arch", arch, "--suite", "full", "--report", fake, error="full/run.py")
        self.assertFalse((fake.parent / "preflight.json").exists())
        full = read_record(self.base / f"raw-{arch}-full.json")
        write_record(fake, dict(full, total=1, passed=1))
        gate("check-report", "--arch", arch, "--suite", "full", "--report", fake, error="full/run.py")
        self.assertFalse((self.root / "evidence.json").exists())
        self.assertFalse(output.exists())
        gate(*check)
        check_key = f"checks_{arch}_smoke"
        check_pin = self.needs["qualify"]["outputs"][check_key]
        self.assertEqual(output.read_text(), f"{check_key}={check_pin}\n")
        output.unlink()
        self.assertEqual(subprocess.check_output(["git", "status", "--porcelain"], cwd=self.repo, env=env), b"")
        self.assertEqual(read_record(self.root / "evidence.json"),
                         read_record(self.inputs / f"checks-{arch}-smoke/evidence.json"))
        downloads = shutil.copytree(self.inputs, self.repo / "inputs")
        self.addCleanup(shutil.rmtree, downloads)
        cancelled = dict(self.needs, qualify={"result": "cancelled"})
        gate("admit", GATE_NEEDS=json.dumps(cancelled), error="qualify did not succeed")
        self.assertFalse(output.exists())
        _, digest = validate_downloads(self.repo, self.batch, self.needs, publish=False)
        gate("recheck", error="job dependency")
        gate("recheck", GATE_NEEDS=json.dumps(self.publisher("f" * 64)), error="differs from admission")
        gate("recheck", GITHUB_JOB="admit", GATE_NEEDS=json.dumps(self.publisher(digest)), error="release job")
        # Correct fixture digests cannot make the reduced checkout releasable.
        for stage, needs in (("admit", self.needs), ("recheck", self.publisher(digest))):
            gate(stage, GATE_NEEDS=json.dumps(needs), **tag,
                 error="BUILD.txt" if stage == "admit" else "missing or unverifiable release tag")
            with self.assertRaisesRegex(GateError, "BUILD.txt"):
                validate_downloads(self.repo, replace(self.batch, ref_name="v1.0.0"), needs, publish=stage == "recheck")
            dirty.touch()
            gate(stage, GATE_NEEDS=json.dumps(needs), error="checkout is not clean")
            dirty.unlink()
            gate(stage, GATE_NEEDS=json.dumps(needs), error="scripts/qualification/full/run.py")
            self.assertFalse((self.repo / "dist").exists())
            self.assertFalse(output.exists())

    def test_two_fresh_downloads_manifest_and_sums(self):
        digest = admit(self.root, self.batch, self.needs, publish=False)
        second = self.root / "publish"
        self.downloads(second)
        self.assertEqual(admit(second, self.batch, self.publisher(digest), publish=True), digest)
        dist = second / "dist"
        self.assertEqual((dist / "SHA256SUMS").read_bytes(), (self.root / "dist/SHA256SUMS").read_bytes())
        doc = load()
        verify_layout(doc)
        steps = doc["jobs"]["publish"]["steps"]
        recheck, = (step["run"] for step in steps if step.get("id") == "verified")
        sums, = (line for line in recheck.splitlines() if line == "(cd dist && sha256sum --strict -c SHA256SUMS)")
        stdout = subprocess.check_output(["bash", "-ec", sums], cwd=second, env=dict(self.env, LC_ALL="C"), text=True)
        self.assertEqual(sorted(stdout.splitlines()), sorted(f"{package(arch)}: OK" for arch in ARCHES))
        manifest, entries = pipeline().validate_release(dist / "release-manifest.json")
        self.assertEqual(manifest["source_commit"], self.batch.sha)
        report = read_record(dist / "BUILD_REPORT.json")
        self.assertEqual({e["target"]: e["archive_sha256"] for e in report["artifacts"]},
                         {e["target"]: e["sha256"] for e in entries})
        qualification = report["qualification"]
        records = qualification["records"]
        self.assertEqual(set(records), set(ARTIFACTS))
        self.assertEqual(qualification["evidence_sha256"], digest)
        self.assertEqual(hashlib.sha256(canonical(records).encode()).hexdigest(), digest)
        self.assertNotIn("not for upload", canonical(report))
        for arch in ARCHES:
            self.assertTrue((dist / package(arch)).samefile(second / "inputs" / f"package-{arch}" / package(arch)))
            for suite in SUITES:
                evidence = read_record(self.inputs / f"checks-{arch}-{suite}/evidence.json")
                self.assertEqual(evidence, records[f"checks-{arch}-{suite}"])
                self.assertNotIn("ignored_payload", evidence)
                self.assertEqual(evidence["run_attempt"], self.batch.run_attempt)
        with self.assertRaises(FileExistsError):
            admit(second, self.batch, self.publisher(digest), publish=True)

    def test_every_dependency(self):
        for publish, good in ((False, self.needs), (True, self.publisher("0" * 64))):
            for job in good:
                for result in ("failure", "skipped", "cancelled", "", None):
                    broken = deepcopy(good)
                    if result is None:
                        del broken[job]
                    else:
                        broken[job]["result"] = result
                    with self.subTest(publish=publish, job=job, result=result), self.assertRaisesRegex(
                            GateError, "did not succeed|job dependency"):
                        admit(self.root, self.batch, broken, publish=publish)
        for value in (None, "", "0" * 64):
            with self.assertRaisesRegex(GateError, "admission|admit: invalid"):
                admit(self.root, self.batch, self.publisher(value), publish=True)

    def test_every_cell(self):
        def reject_at_both_boundaries(pins, exc, **context):
            for publish, needs in ((False, pins), (True, self.publisher("0" * 64) | pins)):
                with self.subTest(publish=publish, **context):
                    with self.assertRaises(exc) as caught:
                        admit(self.root, self.batch, needs, publish=publish)
                    # An invalid cell must fail before comparing the admission digest.
                    self.assertNotIn("differs from admission", str(caught.exception))
                    self.assertNotIn("differs from qualification output", str(caught.exception))

        for arch in ARCHES:
            other = next(a for a in ARCHES if a != arch)
            for suite in SUITES:
                cell = self.inputs / f"checks-{arch}-{suite}"
                evidence = cell / "evidence.json"
                good = read_record(evidence)
                for change in (dict(failed=1), dict(skipped=1), dict(total=0, passed=0), dict(passed=1),
                               dict(passed=True), dict(ok=1), dict(ok=False), dict(failed=False),
                               dict(sha="b" * 40), dict(target=f"{other}-unknown-linux-gnu"),
                               dict(suite="unknown"), dict(archive_sha256="d" * 64), dict(run_id="320"),
                               dict(run_id="local-321"), dict(run_attempt="1"), dict(unexpected=True),
                               dict(report_sha256=None), dict(report_sha256="x" * 64)):
                    evidence.write_text(json.dumps(good | change))
                    reject_at_both_boundaries(producer_needs(self.inputs), GateError, cell=cell.name, change=change)
                for malformed in ("", "{}", "[]", '{"ok":false,"ok":true}'):
                    evidence.write_text(malformed)
                    reject_at_both_boundaries(producer_needs(self.inputs), ValueError, cell=cell.name, malformed=malformed)
                shutil.copyfile(self.fixture / cell.name / evidence.name, evidence)
                backup = cell.rename(self.root / "absent")
                reject_at_both_boundaries(self.needs, GateError, missing=cell.name)
                backup.rename(cell)
        self.assertFalse((self.root / "dist").exists())

    def test_balanced_nonpassing_counts_at_both_boundaries(self):
        records, _ = validate_downloads(self.root, self.batch, self.needs, publish=False)
        for arch in ARCHES:
            for suite in SUITES:
                cell = f"checks-{arch}-{suite}"
                good = records[cell]
                for change in nonpassing_counts(good["total"]):
                    changed = good | change
                    # Match both producer and admission digests to the non-passing report.
                    digest = hashlib.sha256(canonical(records | {cell: changed}).encode()).hexdigest()
                    for publish in (False, True):
                        with self.subTest(cell=cell, change=change, publish=publish), tempfile.TemporaryDirectory(
                                dir=self.root) as tmp:
                            root = Path(tmp)
                            inputs = self.downloads(root)
                            (inputs / cell / "evidence.json").write_text(json.dumps(changed))
                            pins = producer_needs(inputs)
                            needs = self.publisher(digest) | pins if publish else pins
                            with self.assertRaisesRegex(GateError, f"{suite}: empty, failed, skipped or incomplete results"):
                                admit(root, self.batch, needs, publish=publish)
                            self.assertFalse((root / "dist").exists())

    def test_compact_fixed_counts_at_both_boundaries(self):
        records = {key: read_record(self.inputs / key / ("build.json" if key.startswith("package-") else "evidence.json"))
                   for key in ARTIFACTS}
        for arch in ARCHES:
            for suite, total in (("smoke", 21), ("load", 33)):
                cell = f"checks-{arch}-{suite}"
                path = self.inputs / cell / "evidence.json"
                good = records[cell]
                self.assertEqual(good["total"], total)
                for count in (1, total - 1, total + 1):
                    changed = dict(good, total=count, passed=count)
                    path.write_text(json.dumps(changed))
                    # Even a digest matching these exact downloads is not enough.
                    digest = hashlib.sha256(canonical(records | {cell: changed}).encode()).hexdigest()
                    pins = producer_needs(self.inputs)
                    for publish, needs in ((False, pins), (True, self.publisher(digest) | pins)):
                        with self.subTest(cell=cell, count=count, publish=publish), self.assertRaisesRegex(
                                GateError, f"{suite}: wrong qualification count"):
                            admit(self.root, self.batch, needs, publish=publish)
                shutil.copyfile(self.fixture / cell / path.name, path)
        self.assertFalse((self.root / "dist").exists())

    def test_raw_details_cannot_contradict_success_counts(self):
        arch = self.native
        folder = self.inputs / f"package-{arch}"
        raw, out = self.root / "raw.json", self.root / "out.json"
        smoke = read_record(self.base / f"raw-{arch}-smoke.json")
        full = read_record(self.base / f"raw-{arch}-full.json")
        checks = smoke["checks"]
        for change in (dict(source="local-candidate"), dict(sdk="0.18.2"), dict(sandbox_removed=False),
                       dict(binary_sha256="a" * 64), dict(checks=[]), dict(checks=checks[::-1]),
                       dict(checks=[checks[1], *checks[1:]]), dict(checks=checks[:-1]),
                       dict(total=1, passed=1), dict(checks=[dict(checks[0], status="skipped"), *checks[1:]])):
            with self.subTest(smoke=list(change)), self.assertRaisesRegex(GateError, "smoke:"):
                raw.write_text(json.dumps(smoke | change))
                check_report_file(folder, arch, self.batch, "smoke", raw, out, self.pins)
        for change in (dict(origin="local"), dict(complete=False), dict(error="incomplete"),
                       dict(package_binary_sha256="f" * 64)):
            with self.subTest(full=change), self.assertRaisesRegex(GateError, "full:"):
                raw.write_text(json.dumps(full | change))
                check_report_file(folder, arch, self.batch, "full", raw, out, self.pins)
        for number in ("NaN", "Infinity", "1e400"):
            with self.subTest(number=number), self.assertRaisesRegex(GateError, "non-finite"):
                raw.write_text(json.dumps(full)[:-1] + ', "data": [' + number + ']}')
                check_report_file(folder, arch, self.batch, "full", raw, out, self.pins)
        self.assertFalse(out.exists())

    def test_load_needs_real_sample_audit(self):
        arch = self.native
        raw, out = self.root / "raw.json", self.root / "out.json"
        result = read_record(self.base / f"raw-{arch}-full.json")
        checks = dict.fromkeys(LOAD_CHECKS, True)
        binary = hashlib.sha256(self.binary).hexdigest()
        peer = hashlib.sha256((ROOT / "scripts/fixtures/bench_pi_peer.py").read_bytes()).hexdigest()
        result.update(suite="load", origin="github", complete=True, benchmark_exit_code=0, total=len(checks), passed=len(checks),
                      started_unix_ns=10**9, finished_unix_ns=320 * 10**9,
                      package_binary_sha256=binary, qualification_checks=checks, bytes_unchanged=True,
                      config=LOAD_PROFILE, resources=warmup_control() | cli_scope_control(),
                      observation=dict(owned_exe_verified=True, live_binary_sha256=binary, peer_progress=[None],
                                       driver_wall_seconds=318),
                      benchmark_target=dict(release_artifacts_unchanged=True, peer_sha256=peer,
                                            release_artifacts_sha256={"paseo-daemon": binary, "rust-paseo": binary}))
        swapped = checks.copy()
        swapped["other"] = swapped.pop("duration")
        window = (dict(unix_ns=10**9, monotonic_ns=1), dict(unix_ns=321 * 10**9, monotonic_ns=320 * 10**9))
        folder = self.inputs / f"package-{arch}"
        raw.write_text(json.dumps(result))
        with self.assertRaisesRegex(GateError, "missing invocation window"):
            check_report_file(folder, arch, self.batch, "load", raw, out, self.pins)
        for digest in (None, binary, True):
            target = result["benchmark_target"].copy()
            if digest is None:
                del target["peer_sha256"]
            else:
                target["peer_sha256"] = digest
            raw.write_text(json.dumps(dict(result, benchmark_target=target)))
            with self.subTest(peer=digest), self.assertRaisesRegex(GateError, "offline peer"):
                check_report_file(folder, arch, self.batch, "load", raw, out, self.pins, load_window=window)
            self.assertFalse(out.exists())
        # An all-green checklist cannot replace the configuration actually run.
        counts = ("connections", "agents", "payload_bytes", "max_inflight", "cold_runs")
        for config in (None, {}, dict(LOAD_PROFILE, request_rate=True), dict(LOAD_PROFILE, max_inflight=255),
                       dict(LOAD_PROFILE, extra=1), *({**LOAD_PROFILE, k: float(LOAD_PROFILE[k])} for k in counts)):
            changed = result.copy()
            if config is None:
                del changed["config"]
            else:
                changed["config"] = config
            raw.write_text(json.dumps(changed))
            with self.subTest(config=config), self.assertRaisesRegex(GateError, "report workload"):
                check_report_file(folder, arch, self.batch, "load", raw, out, self.pins, load_window=window)
            self.assertFalse(out.exists())
        # A partial checkout may contain checks.py but lack its real driver
        # or observer. The signer must fail at that boundary in this case.
        try:
            load_validator()
        except GateError as error:
            warmup_error = scope_error = validation_error = re.escape(str(error))
        else:
            warmup_error = "inconsistent warmup accounting"
            scope_error = "inconsistent CLI exit scopes"
            validation_error = "sample audit failed"
        for change, reason in (({"origin": "local"}, "local"), ({"complete": False}, "incomplete"),
                               ({"package_binary_sha256": "a" * 64}, "packaged executable"),
                               ({"qualification_checks": swapped}, "checklist"),
                               ({"qualification_checks": dict(checks, duration=1)}, "checklist"),
                               ({"qualification_checks": dict(checks, integrity=False)}, "checklist"),
                               ({"observation": dict(result["observation"], peer_progress=[])}, "peer progress samples"),
                               ({"started_unix_ns": 10**9 - 1}, "outside this invocation"),
                               ({"finished_unix_ns": 321 * 10**9 + 1}, "outside this invocation"),
                               ({"finished_unix_ns": 301 * 10**9}, "insufficient time"),
                               ({"resources": None}, warmup_error),
                               ({"resources": {"cli_warmup_children": result["resources"]["cli_warmup_children"]}}, warmup_error),
                               ({"resources": warmup_control()}, scope_error),
                               ({"resources": dict(result["resources"], cli_cold_children=result["resources"]["cli_collector"])},
                                scope_error),
                               ({}, validation_error)):
            with self.subTest(change=change), self.assertRaisesRegex(GateError, reason):
                raw.write_text(json.dumps(result | change))
                check_report_file(folder, arch, self.batch, "load", raw, out, self.pins, load_window=window)
        self.assertFalse(out.exists())

    def test_same_totals_different_raw_report(self):
        first = self.root / "first"
        self.downloads(first)
        digest = admit(first, self.batch, self.needs, publish=False)
        arch = self.native
        path = self.inputs / f"checks-{arch}-smoke/evidence.json"
        before = read_record(path)
        path.unlink()
        raw = self.root / "raw.json"
        report = read_record(self.base / f"raw-{arch}-smoke.json")
        write_record(raw, dict(report, ignored_payload="different", report_sha256=before["report_sha256"]))
        check_report_file(self.inputs / f"package-{arch}", arch, self.batch, "smoke", raw, path, self.pins)
        after = read_record(path)
        self.assertNotEqual(before["report_sha256"], after["report_sha256"])
        self.assertEqual(after, dict(before, report_sha256=hashlib.sha256(raw.read_bytes()).hexdigest()))
        with self.assertRaisesRegex(GateError, "differs from qualification output"):
            admit(self.root, self.batch, self.publisher(digest), publish=True)
        # Even if all producer outputs match, the original admission must agree.
        with self.assertRaisesRegex(GateError, "differs from admission"):
            admit(self.root, self.batch, self.publisher(digest) | producer_needs(self.inputs), publish=True)

    def test_changed_evidence_between_admission_and_publish(self):
        first = self.root / "first"
        self.downloads(first)
        digest = admit(first, self.batch, self.needs, publish=False)
        path = self.inputs / "checks-x86_64-full/evidence.json"
        changed = read_record(path)
        next(iter(changed["passed_by_shard"].values()))[0] = "f" * 64
        path.write_text(json.dumps(changed))
        with self.assertRaisesRegex(GateError, "differs from qualification output"):
            admit(self.root, self.batch, self.publisher(digest), publish=True)
        # Even if all producer outputs match, the original admission must agree.
        with self.assertRaisesRegex(GateError, "differs from admission"):
            admit(self.root, self.batch, self.publisher(digest) | producer_needs(self.inputs), publish=True)

    def test_changed_bytes_or_wrong_batch(self):
        for arch in ARCHES:
            folder = self.inputs / f"package-{arch}"
            archive = folder / package(arch)
            original = archive.read_bytes()
            archive.write_bytes(original + b"replacement")
            with self.assertRaisesRegex(GateError, "changed bytes"):
                admit(self.root, self.batch, self.needs, publish=False)
            archive.write_bytes(original)
        for stale in (replace(self.batch, run_id="320"), replace(self.batch, run_attempt="1"),
                      replace(self.batch, sha="b" * 40)):
            with self.assertRaisesRegex(GateError, "wrong build receipt"):
                admit(self.root, stale, self.needs, publish=False)
        for extra in ("checks-x86_64-full/extra.json", "package-aarch64/other.tar.gz", "other"):
            path = self.inputs / extra
            path.touch()
            with self.assertRaisesRegex(GateError, "unexpected"):
                admit(self.root, self.batch, self.needs, publish=False)
            path.unlink()

    def test_archive_validation_despite_matching_receipts(self):
        arch = self.native
        folder = self.inputs / f"package-{arch}"
        build = f"Source commit: {'b' * 40}\nTarget: {arch}-unknown-linux-gnu\nRef: main\n".encode()
        candidate_fixture(folder, arch, self.binary, build)
        changed = self.batch.identity(arch, folder / package(arch))
        for path in [folder / "build.json", *(self.inputs / f"checks-{arch}-{s}/evidence.json" for s in SUITES)]:
            path.write_text(json.dumps(read_record(path) | changed))
        with self.assertRaisesRegex(GateError, "BUILD.txt"):
            admit(self.root, self.batch, producer_needs(self.inputs), publish=False)


if __name__ == "__main__":
    unittest.main(verbosity=2, buffer=True)
