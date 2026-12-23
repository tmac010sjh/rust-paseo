#!/usr/bin/env python3
"""Offline prefix regression: python3 scripts/install_prefix/verify.py /path/to/rust-paseo"""

import hashlib
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import tarfile
import tempfile
import unittest

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
DEPLOY = ROOT / "scripts/release/deploy.py"
BINARY = "rust-paseo"
BASE, UPDATE = "a" * 40, "b" * 40  # Fixture identities, not build provenance.


def sha256(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def package(binary: Path, archive: Path, commit: str) -> str:
    build = archive.parent / "BUILD.txt"
    build.write_text(f"Source commit: {commit}\nTarget: {platform.machine()}-unknown-linux-gnu\n",
                     encoding="utf-8")
    with tarfile.open(archive, "w:gz", compresslevel=1) as tar:
        tar.add(binary, arcname=BINARY)
        for path in (build, ROOT / "LICENSE", ROOT / "NOTICE"):
            tar.add(path, arcname=path.name)
    return sha256(archive)


class InstallPrefixTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        temp = tempfile.TemporaryDirectory(dir=HERE, prefix="verify-")
        cls.addClassCleanup(temp.cleanup)
        cls.work = Path(temp.name)
        # Snapshot once: another build may replace the shared CLI during the test.
        cls.source = cls.work / BINARY
        shutil.copyfile(SAMPLE, cls.source)
        cls.source.chmod(0o700)
        cls.binary_sha = sha256(cls.source)
        cls.base = cls.work / "首次 安装.tar.gz"
        cls.base_sha = package(cls.source, cls.base, BASE)
        truncated = cls.work / "truncated"
        with cls.source.open("rb") as stream:
            truncated.write_bytes(stream.read(32))
        truncated.chmod(0o700)
        cls.update = cls.work / "失败 更新.tar.gz"
        cls.update_sha = package(truncated, cls.update, UPDATE)

    def setUp(self):
        temp = tempfile.TemporaryDirectory(dir=self.work)
        self.addCleanup(temp.cleanup)
        self.home = Path(temp.name) / "临时 HOME"
        self.home.mkdir()
        self.env = {"HOME": str(self.home), "PASEO_HOME": str(self.home / "隔离 数据"),
                    "TMPDIR": temp.name, "PATH": "/usr/bin:/bin", "LC_ALL": "C.UTF-8", "PI_OFFLINE": "1"}

    def command(self, *args, error=None):
        result = subprocess.run(args, env=self.env, cwd=self.home, capture_output=True,
                                text=True, timeout=60)
        self.assertEqual(result.returncode, 0 if error is None else 1, result.stderr or result.stdout)
        if error is not None:
            self.assertIn(error, result.stderr)
        return result.stdout

    def probe(self, binary):
        cli = (binary, "--home", self.env["PASEO_HOME"])
        version = self.command(*cli, "--version")
        help_text = self.command(*cli, "--help")
        self.assertTrue(version.startswith("rust-paseo "), version)
        self.assertIn("Usage: rust-paseo", help_text)
        return version, help_text

    def verify_prefix(self, prefix):
        expected = self.probe(self.source)
        current = prefix / "current"
        cli = current / BINARY
        versions = prefix / "versions"
        version = versions / f"{BASE}-{self.base_sha}"
        install = (sys.executable, "-I", "-B", DEPLOY, "--root", prefix, "install")
        original = None
        self.assertFalse(prefix.exists())
        for step, archive, commit, checksum, error in (
            ("first install", self.base, BASE, self.base_sha, None),
            ("repeat install", self.base, BASE, self.base_sha, None),
            ("bad digest", self.update, UPDATE, self.base_sha, "archive SHA256 mismatch"),
            ("truncated CLI", self.update, UPDATE, self.update_sha, "expected little-endian ELF64 executable"),
        ):
            with self.subTest(step=step):
                self.command(*install, "--archive", archive, "--commit", commit, "--sha256", checksum,
                             error=error)
                self.assertEqual(current.readlink(), Path("entry"))
                self.assertEqual(cli.resolve(strict=True), prefix / "entry" / BINARY)
                self.assertEqual(list(versions.iterdir()), [version])
                self.assertTrue(cli.samefile(version / BINARY))
                if original is None:
                    original = cli.stat()
                self.assertTrue(os.path.samestat(original, cli.stat()), "installed file was replaced")
                self.assertEqual(sha256(cli), self.binary_sha)
                self.assertEqual(self.probe(cli), expected)
                self.assertFalse(os.path.lexists(prefix / "previous"))
                self.assertFalse(list(prefix.glob(".stage-*")))
                self.assertFalse((self.home / ".local/opt/rust-paseo").exists())

    def test_spaces_outside_home(self):
        self.verify_prefix(self.home.parent / "custom install prefix")

    def test_chinese_and_spaces_under_home(self):
        self.verify_prefix(self.home / "我的 工具" / "安装位置")


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    SAMPLE = Path(sys.argv.pop(1)).resolve(strict=True)
    if not SAMPLE.is_file() or not os.access(SAMPLE, os.X_OK):
        sys.exit("Expected an executable native rust-paseo file")
    unittest.main(verbosity=2)
