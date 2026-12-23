#!/usr/bin/env python3
"""RP-6L: real filesystem, process death and native execs, no services."""
import fcntl
import multiprocessing
import os
from pathlib import Path
import signal
import subprocess
import sys
import tarfile
import tempfile
import traceback
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "release"))
import deploy


def package(root, label):
    binary = root / deploy.BINARY
    source = f'''#include <stdio.h>
#include <string.h>
int main(int argc, char **argv) {{
    if (argc != 2) return 2;
    puts(!strcmp(argv[1], "--help") ? "Usage: rust-paseo" : "rust-paseo {label}");
    return 0;
}}
'''
    subprocess.run(["cc", "-x", "c", "-o", binary, "-"], input=source, text=True,
                   check=True, timeout=30)
    commit = label * 40
    target = deploy.TARGETS[deploy.platform.machine()][1]
    (root / "BUILD.txt").write_text(f"Source commit: {commit}\nTarget: {target}\n")
    archive = root / f"{label}.tar.gz"
    with tarfile.open(archive, "w:gz") as tar:
        for name in (deploy.BINARY, "BUILD.txt"):
            tar.add(root / name, arcname=name)
        if label == "c":
            for name in ("LICENSE", "NOTICE"):
                (root / name).write_text(name)
                tar.add(root / name, arcname=name)
    return archive, deploy.digest(archive), commit


def interrupt(operation, function, matches, *, before=False):
    """Terminate the child at a real syscall boundary, without running finally."""
    pid = os.fork()
    if not pid:
        signal.alarm(20)
        original = getattr(os, function)

        def hook(*args, **kwargs):
            hit = matches(*args)
            if hit and before:
                os._exit(91)
            result = original(*args, **kwargs)
            if hit:
                os._exit(91)
            return result

        setattr(os, function, hook)
        try:
            operation()
        except BaseException:
            traceback.print_exc()
            os._exit(1)
        os._exit(2)
    code = os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1])
    if code != 91:
        raise AssertionError(f"{function} interruption not reached (exit {code})")


class Transactions(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        tmp = tempfile.TemporaryDirectory(prefix="deploy-elf-")
        cls.addClassCleanup(tmp.cleanup)
        cls.packages = {label: package(Path(tmp.name), label) for label in "abc"}

    def setUp(self):
        tmp = tempfile.TemporaryDirectory(prefix="deploy-tx-")
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name) / "install"
        self.env = {"HOME": tmp.name, "PASEO_HOME": tmp.name, "PATH": "/usr/bin:/bin"}
        self.d = deploy.Deployment(self.root)
        self.install("ab")

    def install(self, labels):
        for label in labels:
            self.d.install(*self.packages[label], service=None)

    def reopen(self):
        self.d = deploy.Deployment(self.root)
        with self.d.locked():
            self.d.audit("inspect")

    def version(self, label):
        _, sha, commit = self.packages[label]
        return self.d.versions / f"{commit}-{sha}"

    def pair(self, current, previous):
        self.assertEqual(os.readlink(self.d.current), "entry")
        for path, label in ((self.d.binary, current), (self.d.previous, previous)):
            result = subprocess.check_output([path, "--version"], env=self.env, text=True, timeout=5)
            self.assertEqual(result.strip(), f"rust-paseo {label}")
            self.assertTrue(path.samefile(self.version(label) / deploy.BINARY))

    def test_interrupted_pin_preparation_is_not_a_committed_request(self):
        interrupt(self.d.rollback, "link", lambda src, dst: dst == self.d.pins["target"])
        self.reopen()
        self.pair("b", "a")
        self.assertFalse(self.d.journal.exists())
        self.d.rollback()
        self.pair("a", "b")

    def test_publication_link_interruption_and_unowned_name(self):
        pending = self.root / deploy.NEXT_LINK
        interrupt(self.d.rollback, "link", lambda src, dst: dst == pending)
        self.assertTrue(pending.samefile(self.d.binary))
        self.reopen()
        self.assertFalse(pending.exists())
        self.pair("a", "b")
        self.d.rollback()
        pending.write_text("not a staging link")
        with self.assertRaises(deploy.DeployError):
            self.d.prune(0)
        self.assertEqual(pending.read_text(), "not a staging link")

    def test_unknown_switch_pin_blocks_recovery(self):
        interrupt(self.d.rollback, "replace", lambda src, dst: dst == self.d.previous)
        target = self.d.pins["target"]
        other = self.root / "other"
        other.write_text("not the pinned file")
        other.replace(target)
        with self.assertRaises(deploy.DeployError):
            self.d.prune(0)
        self.assertEqual(target.read_text(), "not the pinned file")
        self.assertTrue(self.d.journal.is_file())
        self.assertEqual(len(list(self.d.versions.iterdir())), 2)

    def test_flock_covers_recovery_and_concurrent_retry(self):
        interrupt(self.d.rollback, "replace", lambda src, dst: dst == self.d.previous)
        ctx = multiprocessing.get_context("fork")
        parent, child = ctx.Pipe()

        class PausedRecovery(deploy.Deployment):
            def _recover_switch(self):
                child.send("recovering")
                child.recv()  # stop immediately before recovery while holding the real lock
                return super()._recover_switch()

        worker = ctx.Process(target=PausedRecovery(self.root).prune, args=(0,))
        worker.start()
        child.close()
        try:
            self.assertTrue(parent.poll(15))
            self.assertEqual(parent.recv(), "recovering")
            with (self.root / ".deploy.lock").open("a") as lock:
                with self.assertRaises(BlockingIOError):
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            with subprocess.Popen([sys.executable, "-B", deploy.__file__, "--root", self.root,
                                   "rollback"], env=self.env) as retry:
                try:
                    with self.assertRaises(subprocess.TimeoutExpired):
                        retry.wait(timeout=0.25)
                    self.assertTrue(self.d.binary.samefile(self.d.previous))
                    parent.send("resume")
                    self.assertEqual(retry.wait(timeout=30), 0)
                finally:
                    if retry.poll() is None:
                        retry.kill()
            worker.join(10)
            self.assertEqual(worker.exitcode, 0)
        finally:
            parent.close()
            if worker.is_alive():
                worker.terminate()
                worker.join(5)
        self.pair("a", "b")
        self.assertFalse(self.d.journal.exists())

    def test_exit_after_previous(self):
        interrupt(self.d.rollback, "replace", lambda src, dst: dst == self.d.previous)
        self.reopen()
        self.pair("a", "b")
        self.d.prune(0)
        self.d.rollback()
        self.pair("a", "b")
        self.d.rollback()
        self.pair("b", "a")

    def test_exit_after_entry_then_direct_retry(self):
        interrupt(self.d.rollback, "replace", lambda src, dst: dst == self.d.entry / deploy.BINARY)
        deploy.Deployment(self.root).rollback()
        self.pair("a", "b")

    def test_exit_during_recovery_then_new_install(self):
        interrupt(self.d.rollback, "replace", lambda src, dst: dst == self.d.previous)
        interrupt(lambda: self.d.prune(0), "replace", lambda src, dst: dst == self.d.entry / deploy.BINARY)
        self.reopen()
        self.pair("a", "b")
        self.install("c")
        self.d.rollback()  # new request, not an acknowledgement of the earlier A/B pair
        self.pair("a", "c")

    def test_exit_during_pin_cleanup(self):
        interrupt(self.d.rollback, "unlink", lambda path: path == self.d.pins["old"])
        self.reopen()
        self.d.rollback()
        self.pair("a", "b")
        self.assertFalse(self.d.journal.exists())
        self.assertFalse(any(path.exists() for path in self.d.pins.values()))

    def test_keyed_retry_and_distinct_request(self):
        interrupt(lambda: self.d.rollback(request_id="first"), "replace",
                  lambda src, dst: dst == self.d.previous)
        self.reopen()
        for key, pair in [("first", "ab"), ("first", "ab"), ("second", "ba"), ("second", "ba")]:
            subprocess.run([sys.executable, "-B", deploy.__file__, "--root", self.root,
                            "rollback", "--request-id", key], env=self.env, check=True, timeout=20)
            self.pair(*pair)

    def test_interrupted_install_on_both_sides_of_entry(self):
        entry = self.d.entry / deploy.BINARY
        for before, pair in ((True, "ba"), (False, "cb")):
            interrupt(lambda: self.install("c"), "replace", lambda src, dst: dst == entry, before=before)
            self.reopen()
            self.pair(*pair)
            self.assertFalse((self.root / deploy.NEXT_LINK).exists())
        self.d.rollback()  # an interrupted install is not a rollback retry
        self.pair("b", "c")

    def test_interrupted_error_restore(self):
        def fail_after_switch():
            audit = self.d.audit

            def failing_audit(action, **details):
                if action == "switched":
                    raise OSError("injected audit error after publication")
                return audit(action, **details)

            self.d.audit = failing_audit
            self.install("c")

        interrupt(fail_after_switch, "replace", lambda src, dst: (
            dst == self.d.entry / deploy.BINARY and Path(src).samefile(self.d.pins["old"])))
        self.reopen()
        self.pair("b", "a")

    def test_prune_before_rename_and_after_rmdir(self):
        self.install("c")
        interrupt(lambda: self.d.prune(0), "rename", lambda src, dst: dst == self.d.trash, before=True)
        self.reopen()
        self.assertTrue(self.version("a").is_dir())
        interrupt(lambda: self.d.prune(0), "rmdir", lambda path: path == self.d.trash)
        self.reopen()
        self.assertFalse(self.version("a").exists())
        self.assertFalse(self.d.prune_journal.exists())
        self.pair("c", "b")
        self.install("a")
        self.pair("a", "c")

    def test_prune_recovery_interrupted_and_optional_members(self):
        self.install("cab")  # C has LICENSE and NOTICE
        interrupt(lambda: self.d.prune(0), "rename", lambda src, dst: dst == self.d.trash)
        self.assertFalse(self.version("c").exists())
        interrupt(self.reopen, "unlink", lambda path: Path(path).name == "NOTICE")
        self.reopen()
        self.assertFalse(self.d.trash.exists())
        self.assertEqual(self.d.prune(0), [])
        self.pair("b", "a")
        self.install("c")
        self.pair("c", "b")

    def test_unknown_version_objects_rejected_before_any_removal(self):
        self.install("c")
        stale = self.version("a")
        os.utime(stale, (2000000000, 2000000000))
        self.assertEqual(self.d.prune(1), [])  # keep still counts by mtime
        unknown = self.d.versions / "unowned"
        unknown.mkdir()
        os.utime(unknown, (1, 1))
        with self.assertRaises(deploy.DeployError):
            self.d.prune(0)
        self.assertTrue(stale.is_dir())
        unknown.rmdir()
        unknown.symlink_to(self.root / "missing")
        with self.assertRaises(deploy.DeployError):
            self.d.prune(0)
        self.assertTrue(unknown.is_symlink())
        unknown.unlink()
        nested = self.version("b") / "extra"
        nested.write_bytes(b"do not remove")
        with self.assertRaises(deploy.DeployError):
            self.d.prune(0)
        self.assertEqual(nested.read_bytes(), b"do not remove")
        nested.unlink()
        build = stale / "BUILD.txt"
        build.unlink()
        build.symlink_to(self.version("b") / "BUILD.txt")
        with self.assertRaises(deploy.DeployError):
            self.d.prune(0)
        self.assertTrue(build.is_symlink())
        self.assertTrue((stale / deploy.BINARY).exists())
        self.pair("c", "b")

    def test_unowned_and_changed_trash_refused(self):
        self.install("c")
        self.d.trash.mkdir()
        with self.assertRaises(deploy.DeployError):
            self.d.prune(0)
        self.d.trash.rmdir()
        interrupt(lambda: self.d.prune(0), "rename", lambda src, dst: dst == self.d.trash)
        contents = set(self.d.trash.iterdir())
        extra = self.d.trash / "unowned"
        extra.symlink_to(self.d.binary)
        with self.assertRaises(deploy.DeployError):
            self.install("a")
        self.assertEqual(set(self.d.trash.iterdir()), contents | {extra})
        self.pair("c", "b")
        extra.unlink()
        replacement = self.root / "replacement"
        replacement.write_text("do not remove")
        replacement.replace(self.d.trash / "BUILD.txt")
        with self.assertRaises(deploy.DeployError):
            self.reopen()
        self.assertEqual(set(self.d.trash.iterdir()), contents)

    def test_legacy_partial_version_only_accepts_identical_survivors(self):
        self.install("c")
        stale = self.version("a")
        (stale / deploy.BINARY).unlink()
        build = stale / "BUILD.txt"
        original = build.read_bytes()
        build.write_bytes(b"modified")
        with self.assertRaises(deploy.DeployError):
            self.install("a")
        self.assertFalse((stale / deploy.BINARY).exists())
        self.assertEqual(build.read_bytes(), b"modified")
        build.write_bytes(original)
        self.install("a")
        self.pair("a", "c")
        self.assertEqual(self.d.prune(0), [self.version("b").name])

    def test_legacy_import_survives_rollback_crash(self):
        original = self.version("a") / deploy.BINARY
        self.root = self.root.parent / "legacy"
        self.root.mkdir()
        self.d = deploy.Deployment(self.root)
        self.d.current.symlink_to(original.parent)
        self.install("b")
        self.assertFalse(self.d.previous.samefile(original))
        interrupt(self.d.rollback, "replace", lambda src, dst: dst == self.d.previous)
        self.reopen()
        self.assertEqual(self.d.prune(0), [])
        self.d.rollback()
        self.assertEqual(self.d.binary.read_bytes(), original.read_bytes())
        self.assertTrue(self.d.previous.samefile(self.version("b") / deploy.BINARY))
        self.assertFalse(self.d.binary.samefile(original))

    def test_reinstall_after_partial_prune(self):
        self.install("c")
        interrupt(lambda: self.d.prune(0), "unlink", lambda path: Path(path).name == deploy.BINARY)
        self.d = deploy.Deployment(self.root)
        self.install("a")
        self.pair("a", "c")


if __name__ == "__main__":
    unittest.main(verbosity=2)
