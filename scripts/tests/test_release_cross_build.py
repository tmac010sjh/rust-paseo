from __future__ import annotations

import importlib.util
import json
import os
from pathlib import Path
import subprocess
import tarfile
import tempfile
import time
import unittest
from unittest import mock

SCRIPT = Path(__file__).parents[1] / "qualification/support/cross_build.py"
SPEC = importlib.util.spec_from_file_location("release_cross_build", SCRIPT)
cross = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(cross)


class CrossBuildTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="paseo-cross-build-test-")
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.repo = self.root / "repo"
        self.repo.mkdir()
        subprocess.run(["git", "init", "-q", str(self.repo)], check=True)
        subprocess.run(["git", "-C", str(self.repo), "config", "user.name", "test"], check=True)
        subprocess.run(["git", "-C", str(self.repo), "config", "user.email", "test@example.invalid"], check=True)
        (self.repo / "Cargo.toml").write_text('[workspace]\n[workspace.package]\nversion="0.1.0"\n')
        subprocess.run(["git", "-C", str(self.repo), "add", "Cargo.toml"], check=True)
        subprocess.run(["git", "-C", str(self.repo), "commit", "-qm", "fixture"], check=True)
        self.commit = subprocess.check_output(["git", "-C", str(self.repo), "rev-parse", "HEAD"], text=True).strip()

    def test_resolves_full_commit_and_rejects_tracked_and_untracked_dirty_input(self):
        self.assertEqual(cross.resolve_commit(self.repo, "HEAD"), self.commit)
        with (self.repo / "Cargo.toml").open("a") as stream:
            stream.write("# tracked edit\n")
        with self.assertRaisesRegex(cross.CrossBuildError, "dirty source tree"):
            cross.resolve_commit(self.repo, "HEAD")
        subprocess.run(["git", "-C", str(self.repo), "checkout", "--", "Cargo.toml"], check=True)
        (self.repo / "untracked.txt").write_text("dirty\n")
        with self.assertRaisesRegex(cross.CrossBuildError, "dirty source tree"):
            cross.resolve_commit(self.repo, "HEAD")

    def test_linked_checkout_observes_main_cargo_queue_unless_overridden(self):
        linked = self.root / "linked"
        subprocess.run(["git", "-C", self.repo, "worktree", "add", "--detach", "-q", linked], check=True)
        with mock.patch.dict(os.environ, {"RUST_PASEO_COMPILE_QUEUE_DIR": ""}):
            for checkout in (self.repo, linked):
                self.assertEqual(cross.compile_queue_dir(checkout), self.repo / "target/.compile-queue")
            override = self.root / "custom-queue"
            os.environ["RUST_PASEO_COMPILE_QUEUE_DIR"] = str(override)
            self.assertEqual(cross.compile_queue_dir(linked), override)

    def test_rejects_target_directory_that_could_contain_a_stale_binary(self):
        target = self.root / "target-x86"
        target.mkdir()
        with mock.patch.object(cross.subprocess, "Popen") as popen:
            with self.assertRaisesRegex(cross.CrossBuildError, "not fresh"):
                cross.queued_build("cargo", self.repo, target, "x86_64-unknown-linux-gnu",
                                   self.root / "queue", 2)
            popen.assert_not_called()

    def test_timeout_terminates_cargo_descendants_as_a_process_group(self):
        child_pid_file = self.root / "child.pid"
        launcher = self.root / "cargo-fake"
        child_code = (
            "import os,signal,time; signal.signal(signal.SIGTERM, signal.SIG_IGN); "
            f"open({str(child_pid_file)!r}, 'w').write(str(os.getpid())); time.sleep(60)"
        )
        launcher.write_text(
            f"#!{cross.sys.executable}\nimport subprocess,time\n"
            f"subprocess.Popen([{cross.sys.executable!r}, '-c', {child_code!r}])\n"
            "time.sleep(60)\n"
        )
        launcher.chmod(0o755)
        target = self.root / "fresh-target"
        with self.assertRaisesRegex(cross.CrossBuildError, "process tree terminated"):
            cross.queued_build(str(launcher), self.repo, target, "aarch64-unknown-linux-gnu",
                               self.root / "queue", 1)
        self.assertTrue(child_pid_file.exists(), "fake Cargo child was not started")
        child_pid = int(child_pid_file.read_text())
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline:
            try:
                stat_fields = Path(f"/proc/{child_pid}/stat").read_text().split(") ", 1)[1].split()
            except FileNotFoundError:
                stat_fields = []
            if not stat_fields or stat_fields[0] == "Z":
                break
            time.sleep(0.02)
        self.assertTrue(not stat_fields or stat_fields[0] == "Z",
                        "timed-out queued build left a live child process")

    def test_expired_pipeline_deadline_is_not_reset_between_stages(self):
        with self.assertRaisesRegex(cross.CrossBuildError, "deadline expired before x86_64 build"):
            cross._remaining_timeout(time.monotonic() - 0.01, "x86_64 build")

    def test_smoke_isolates_both_probes_and_checks_exact_version_and_deadline(self):
        binary = self.root / "rust-paseo"
        binary.write_text(
            '#!/bin/sh\nset -eu\n'
            'test "$HOME" = "$PWD" && test "$PASEO_HOME" = "$PWD" || exit 2\n'
            'test -z "${PASEO_HOST-}" && test "$PI_OFFLINE" = 1 || exit 3\n'
            'case "$1" in\n'
            '  --version) echo "rust-paseo 0.1.0-rc.1" ;;\n'
            '  --help) echo "Usage: rust-paseo" ;;\n'
            '  *) exit 4 ;;\n'
            'esac\n'
        )
        binary.chmod(0o755)
        deadline = time.monotonic() + 10
        with mock.patch.dict(os.environ, {"PASEO_HOST": "must-not-be-forwarded"}):
            with self.assertRaisesRegex(cross.CrossBuildError, "workspace version"):
                cross.cli_smoke(binary, "0.1.0", deadline)
            with mock.patch.object(cross, "_remaining_timeout", wraps=cross._remaining_timeout) as budget:
                result = cross.cli_smoke(binary, "0.1.0-rc.1", deadline)
        self.assertEqual([item["first_line"] for item in result["checks"]],
                         ["rust-paseo 0.1.0-rc.1", "Usage: rust-paseo"])
        self.assertEqual(budget.call_args_list,
                         [mock.call(deadline, "native --version"), mock.call(deadline, "native --help")])

    def test_rejects_wrong_architecture_binary(self):
        binary = self.root / "native"
        subprocess.run(["cc", "-x", "c", "-o", str(binary), "-"], input="int main(void){return 0;}\n",
                       text=True, capture_output=True, check=True, timeout=30)
        native = cross.pipeline.platform.machine()
        other = "x86_64" if native == "aarch64" else "aarch64"
        self.assertEqual(cross.pipeline.inspect_binary(binary, native)["elf_machine"],
                         cross.pipeline.TARGETS[native]["machine"])
        with self.assertRaisesRegex(cross.pipeline.PipelineError, "ELF machine does not match"):
            cross.pipeline.inspect_binary(binary, other)

    def test_packaged_binary_and_archive_must_match_the_build_record(self):
        native = cross.pipeline.platform.machine()
        triple = cross.pipeline.TARGETS[native]["triple"]
        binary = self.root / "rust-paseo"
        subprocess.run(["cc", "-x", "c", "-o", binary, "-"], input="int main(void){return 0;}\n",
                       text=True, capture_output=True, check=True, timeout=30)
        for name in ("LICENSE", "NOTICE"):
            (self.repo / name).write_text(name)
        path = self.root / f"rust-paseo-{native}.tar.gz"
        package = cross.make_archive(binary, self.repo, self.commit, triple, path)
        record = {"artifact_sha256": cross.sha256(binary), "artifact_size_bytes": binary.stat().st_size,
                  "elf_machine": cross.pipeline.TARGETS[native]["machine"], "archive": package}
        entry = {"target": native, "triple": triple, "archive": path.name,
                 "path": path, "sha256": package["sha256"]}
        details = cross.pipeline.validate_artifact({"source_commit": self.commit}, entry)
        inspected = {**entry, **details}
        cross.verify_packaged_artifact(record, inspected)
        for field in ("binary_sha256", "binary_size_bytes", "elf_machine",
                      "archive_sha256", "archive_size_bytes", "archive"):
            with self.subTest(field=field), self.assertRaisesRegex(cross.CrossBuildError, field):
                cross.verify_packaged_artifact(record, {**inspected, field: "mismatch"})

    def test_archive_has_only_validated_release_member_names(self):
        binary = self.root / "rust-paseo"
        binary.write_bytes(b"fixture executable")
        binary.chmod(0o755)
        snapshot = self.root / "snapshot"
        snapshot.mkdir()
        (snapshot / "LICENSE").write_text("license\n")
        (snapshot / "NOTICE").write_text("notice\n")
        out = self.root / "release" / "rust-paseo-aarch64.tar.gz"
        result = cross.make_archive(binary, snapshot, self.commit, "aarch64-unknown-linux-gnu", out)
        with tarfile.open(out, "r:gz") as archive:
            self.assertEqual(set(archive.getnames()), {"rust-paseo", "BUILD.txt", "LICENSE", "NOTICE"})
            build = archive.extractfile("BUILD.txt").read().decode()
        self.assertIn(self.commit, build)
        self.assertEqual(result["sha256"], cross.sha256(out))

    def test_one_target_failure_leaves_no_manifest_or_release_directory(self):
        output = self.root / "out" / "release"
        # Resolve tools locally even on runners without QEMU. Neither tool
        # may be run in this injected pre-packaging failure.
        cargo = self.root / "cargo"
        qemu = self.root / "qemu"
        for tool in (cargo, qemu):
            tool.write_text("#!/bin/sh\nexit 97\n")
            tool.chmod(0o700)
        with mock.patch.object(cross, "queued_build", side_effect=cross.CrossBuildError("target failed")) as build:
            with self.assertRaisesRegex(cross.CrossBuildError, "QEMU"):
                cross.build(self.repo, "HEAD", output, str(cargo), str(self.root / "missing"), timeout=2)
            build.assert_not_called()
            with self.assertRaisesRegex(cross.CrossBuildError, "target failed"):
                cross.build(self.repo, "HEAD", output, str(cargo), str(qemu), timeout=2)
            build.assert_called_once()
        self.assertFalse(output.exists())
        self.assertFalse((output.parent / "release-manifest.json").exists())
        self.assertFalse((output.parent / "BUILD_REPORT.json").exists())

    def test_refuses_to_reuse_an_existing_release_directory(self):
        out = self.root / "release"
        out.mkdir()
        with self.assertRaisesRegex(cross.CrossBuildError, "already exists"):
            cross.build(self.repo, "HEAD", out, "cargo", "qemu-x86_64-static", timeout=2)


if __name__ == "__main__":
    unittest.main()
