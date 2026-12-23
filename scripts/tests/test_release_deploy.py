#!/usr/bin/env python3
"""Isolated regressions for the executable deployment transaction (no daemon/model)."""
import concurrent.futures
import errno
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import shutil
import struct
import subprocess
import tarfile
import tempfile
import threading
import unittest
from unittest import mock

SPEC = importlib.util.spec_from_file_location("release_deploy", Path(__file__).parents[1] / "release/deploy.py")
deploy = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(deploy)


def package(root, binary, commit="a" * 40, *, mode=0o755, members=None):
    output = root / f"package-{len(list(root.glob('package-*')))}.tar.gz"
    build = f"Source commit: {commit}\nTarget: {deploy.TARGETS[deploy.platform.machine()][1]}\n".encode()
    with tarfile.open(output, "w:gz") as tar:
        for name, data, filemode in (members if members is not None else [
                ("rust-paseo", binary, mode), ("BUILD.txt", build, 0o644)]):
            info = tarfile.TarInfo(name)
            info.size, info.mode = len(data), filemode
            tar.addfile(info, io.BytesIO(data))
    return output, deploy.digest(output), commit


class FakeService:
    def __init__(self, failures=0):
        self.failures = failures
        self.calls = []

    def restart(self, binary):
        self.calls.append(deploy.digest(binary))
        if len(self.calls) <= self.failures:
            raise deploy.DeployError("injected restart/health failure")


class DeploymentTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.fixtures = tempfile.TemporaryDirectory(prefix="paseo-deploy-fixtures-")
        cls.binaries = []
        # Real native ELF execs exercise kernel path lookup and PT_INTERP without
        # requiring a Rust rebuild, touching production, or consuming model quota.
        for version in (1, 2, 3):
            binary = Path(cls.fixtures.name) / f"cli-{version}"
            source = ('#include <stdio.h>\n#include <string.h>\n'
                      'int main(int n,char **v) { if(n>1 && !strcmp(v[1],"--help")) '
                      'puts("Usage: rust-paseo"); else '
                      f'puts("rust-paseo {version}"); return 0; }}\n')
            subprocess.run(["cc", "-x", "c", "-o", str(binary), "-"], input=source,
                           text=True, capture_output=True, check=True, timeout=30)
            cls.binaries.append(binary.read_bytes())

    @classmethod
    def tearDownClass(cls):
        cls.fixtures.cleanup()

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="paseo-deploy-test-")
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.deployment = deploy.Deployment(self.root / "install")
        self.first = package(self.root, self.binaries[0])
        self.second = package(self.root, self.binaries[1], "b" * 40)
        self.third = package(self.root, self.binaries[2], "c" * 40)

    def install_first(self):
        self.deployment.install(*self.first)
        return deploy.digest(self.deployment.binary)

    def events(self):
        return [json.loads(line) for line in (self.deployment.root / "deploy.jsonl").read_text().splitlines()]

    def test_missing_executable_reproduces_errno_then_verified_install_repairs_entry(self):
        d = self.deployment
        d.root.mkdir()
        (d.root / "current").symlink_to("deleted-version")
        with self.assertRaises(FileNotFoundError) as failure:
            subprocess.run([str(d.binary), "stop", "offline-agent"], check=False)
        self.assertEqual(failure.exception.errno, errno.ENOENT)
        service = FakeService()
        d.install(*self.first, service)
        self.assertEqual(len(service.calls), 1)
        self.assertEqual(os.readlink(d.current), "entry")
        self.assertIn("rust-paseo 1", subprocess.check_output([str(d.binary), "--version"], text=True))
        before = self.events()[0]
        self.assertEqual(before["current"]["symlink"], "deleted-version")
        self.assertEqual(before["binary"]["error"], "FileNotFoundError")
        self.assertTrue(self.events()[-1]["binary"]["interpreter_executable"])

    def test_service_validates_before_resetting_start_limit_and_restarting(self):
        self.install_first()
        service = deploy.Service("isolated-deploy.service", self.root)
        completed = subprocess.CompletedProcess([], 0, "", "")
        with mock.patch.object(deploy.subprocess, "run", return_value=completed) as command, \
                mock.patch.object(service, "wait_healthy"), \
                mock.patch.object(deploy, "verify_binary") as verify:
            service.restart(self.deployment.binary)
            verify.assert_called_once_with(self.deployment.binary)
            self.assertEqual([call.args[0] for call in command.call_args_list], [
                ["systemctl", "reset-failed", service.name],
                ["systemctl", "restart", service.name],
                ["systemctl", "is-active", "--quiet", service.name],
            ])
        with mock.patch.object(deploy.subprocess, "run") as command, \
                mock.patch.object(deploy, "verify_binary", side_effect=deploy.DeployError("bad ELF")):
            with self.assertRaises(deploy.DeployError):
                service.restart(self.deployment.binary)
            command.assert_not_called()

    def test_same_version_can_recover_a_stopped_daemon(self):
        self.install_first()
        service = FakeService()
        self.deployment.install(*self.first, service)
        self.assertEqual(len(service.calls), 1)

    def test_legacy_current_is_atomically_adopted_and_original_target_is_retained(self):
        d = self.deployment
        legacy = d.root / "legacy"
        legacy.mkdir(parents=True)
        original = legacy / deploy.BINARY
        original.write_bytes(self.binaries[0])
        original.chmod(0o755)
        d.current.symlink_to(legacy)
        d.install(*self.second)
        self.assertEqual(original.read_bytes(), self.binaries[0])
        self.assertEqual(d.previous.read_bytes(), self.binaries[0])
        self.assertEqual(d.binary.read_bytes(), self.binaries[1])
        d.rollback()
        self.assertEqual(d.binary.read_bytes(), self.binaries[0])
        # An unmanaged installer must not be able to mutate our imported inode.
        original.write_bytes(b"corrupt legacy version")
        self.assertEqual(d.binary.read_bytes(), self.binaries[0])

    def test_bad_packages_never_restart_daemon_or_replace_valid_entry(self):
        old = self.install_first()
        service = FakeService()
        wrong_arch = bytearray(self.binaries[1])
        struct.pack_into("<H", wrong_arch, 18, 62 if deploy.platform.machine() == "aarch64" else 183)
        bad_interpreter = bytearray(self.binaries[1])
        interpreter = deploy.elf_info(self.deployment.binary)["interpreter"].encode()
        self.assertIn(interpreter, bad_interpreter)
        bad_interpreter = bad_interpreter.replace(interpreter, b"/" + b"x" * (len(interpreter) - 1))
        invalid = [
            (self.root / "missing.tar.gz", "0" * 64, "a" * 40),
            (self.second[0], "0" * 64, self.second[2]),
            (self.second[0], self.second[1], "c" * 40),
            package(self.root, b"#!/does/not/exist\n"),
            package(self.root, bytes(wrong_arch)),
            package(self.root, bytes(bad_interpreter)),
            package(self.root, self.binaries[1], mode=0o644),
            package(self.root, b"", members=[("../escape", b"data", 0o755)]),
            package(self.root, b"", members=[("rust-paseo", self.binaries[1], 0o755)]),
            package(self.root, b"", members=[("rust-paseo", self.binaries[1], 0o755),
                                               ("BUILD.txt", b"b" * (deploy.MAX_BUILD_SIZE + 1), 0o644)]),
            package(self.root, b"", members=[("rust-paseo", self.binaries[1], 0o755)] * 2),
        ]
        invalid.append(package(self.root, b"", members=[("rust-paseo", b"not ELF", 0o755),
                                                       ("BUILD.txt", b"bad metadata", 0o644)]))
        for candidate in invalid:
            with self.subTest(candidate=str(candidate[0])):
                with self.assertRaises((deploy.DeployError, OSError)):
                    self.deployment.install(*candidate, service)
                self.assertEqual(deploy.digest(self.deployment.binary), old)
                self.assertEqual(service.calls, [])
                subprocess.run([str(self.deployment.binary), "--help"], capture_output=True, check=True)

    def test_missing_elf_interpreter_reproduces_enoent_for_existing_binary(self):
        self.install_first()
        d = self.deployment
        interpreter = deploy.elf_info(d.binary)["interpreter"].encode()
        broken = self.root / "missing-loader"
        broken.write_bytes(self.binaries[1].replace(interpreter, b"/" + b"x" * (len(interpreter) - 1)))
        broken.chmod(0o755)
        self.assertTrue(broken.is_file() and os.access(broken, os.X_OK))
        with self.assertRaises(FileNotFoundError) as failure:
            subprocess.run([str(broken), "--version"], capture_output=True, check=False)
        self.assertEqual(failure.exception.errno, errno.ENOENT)
        with self.assertRaisesRegex(deploy.DeployError, "interpreter"):
            deploy.verify_binary(broken)

    def test_symlink_and_hardlink_package_members_are_rejected(self):
        self.install_first()
        for kind in (tarfile.SYMTYPE, tarfile.LNKTYPE):
            archive = self.root / "links.tar.gz"
            with tarfile.open(archive, "w:gz") as tar:
                member = tarfile.TarInfo("rust-paseo")
                member.type, member.linkname = kind, "/bin/true"
                tar.addfile(member)
            with self.assertRaises(deploy.DeployError):
                self.deployment.install(archive, deploy.digest(archive), "a" * 40)

    def test_rollback_rejects_relative_symlink_before_it_can_be_rebased(self):
        old = self.install_first()
        d = self.deployment
        d.previous.symlink_to("entry/rust-paseo")
        self.assertTrue(d.previous.exists())
        service = FakeService()
        with self.assertRaisesRegex(deploy.DeployError, "regular file"):
            d.rollback(service)
        self.assertEqual(deploy.digest(d.binary), old)
        self.assertEqual(service.calls, [])
        subprocess.run([str(d.binary), "--version"], capture_output=True, check=True)

    def test_restart_failure_restores_verified_entry_and_restarts_old_daemon(self):
        old = self.install_first()
        service = FakeService(failures=1)
        with self.assertRaises(deploy.DeployError):
            self.deployment.install(*self.second, service)
        self.assertEqual(service.calls, [hashlib.sha256(self.binaries[1]).hexdigest(), old])
        self.assertEqual(deploy.digest(self.deployment.binary), old)
        self.assertIn("restored", [event["action"] for event in self.events()])

    def test_failed_daemon_recovery_keeps_old_executable_and_reports_failure(self):
        old = self.install_first()
        service = FakeService(failures=2)
        with self.assertRaisesRegex(deploy.DeployError, "daemon recovery failed"):
            self.deployment.install(*self.second, service)
        self.assertEqual(deploy.digest(self.deployment.binary), old)
        self.assertIn("recovery_failed", [event["action"] for event in self.events()])

    def test_switch_failure_leaves_valid_old_entry(self):
        old = self.install_first()
        link = deploy.atomic_link
        failed = False

        def fail_once(source, destination):
            nonlocal failed
            if destination == self.deployment.entry / deploy.BINARY and not failed:
                failed = True
                raise OSError("injected atomic replace failure")
            return link(source, destination)

        with mock.patch.object(deploy, "atomic_link", side_effect=fail_once):
            with self.assertRaises(deploy.DeployError):
                self.deployment.install(*self.second)
        self.assertEqual(deploy.digest(self.deployment.binary), old)

    def test_prune_protects_current_and_previous_and_explicit_rollback_works(self):
        self.install_first()
        self.deployment.install(*self.second)
        self.assertEqual(self.deployment.prune(keep=0), [])
        self.assertEqual(len(list(self.deployment.versions.iterdir())), 2)
        self.deployment.rollback()
        self.assertEqual(self.deployment.binary.read_bytes(), self.binaries[0])
        self.assertEqual(self.deployment.previous.read_bytes(), self.binaries[1])
        self.deployment.prune(keep=0)
        self.assertEqual(len(list(self.deployment.versions.iterdir())), 2)
        self.deployment.install(*self.third)
        removed = self.deployment.prune(keep=0)
        self.assertEqual(len(removed), 1)
        self.assertTrue(self.deployment.binary.exists() and self.deployment.previous.exists())
        self.deployment.rollback()
        self.assertEqual(self.deployment.binary.read_bytes(), self.binaries[0])

    def test_concurrent_process_cli_install_and_prune_have_no_missing_executable(self):
        self.install_first()
        script = Path(deploy.__file__)
        begin = threading.Barrier(3)

        def readers():
            begin.wait(timeout=10)
            for _ in range(400):
                result = subprocess.run([str(self.deployment.binary), "--version"], capture_output=True,
                                        text=True, check=True, timeout=10)
                self.assertIn(result.stdout.strip(), ("rust-paseo 1", "rust-paseo 2", "rust-paseo 3"))
            return 400

        def publisher():
            begin.wait(timeout=10)
            for i in range(12):
                archive, checksum, commit = (self.first, self.second, self.third)[i % 3]
                subprocess.run(["python3", str(script), "--root", str(self.deployment.root), "install",
                                "--archive", str(archive), "--sha256", checksum, "--commit", commit],
                               capture_output=True, check=True, timeout=20)

        def cleaner():
            begin.wait(timeout=10)
            for _ in range(12):
                subprocess.run(["python3", str(script), "--root", str(self.deployment.root), "prune", "--keep", "0"],
                               capture_output=True, check=True, timeout=20)

        with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
            futures = [pool.submit(fn) for fn in (readers, publisher, cleaner)]
            results = [future.result(timeout=120) for future in futures]
        self.assertEqual(results[0], 400)
        self.deployment.prune(keep=0)
        self.assertTrue(any(event.get("removed") for event in self.events()))
        self.assertTrue(self.deployment.binary.exists())
        self.assertFalse(list(self.deployment.root.glob(".stage-*")))


if __name__ == "__main__":
    unittest.main()
