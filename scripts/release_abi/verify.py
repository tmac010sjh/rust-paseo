#!/usr/bin/env python3
"""Offline end-to-end verification: verify.py /path/to/native/rust-paseo."""
from __future__ import annotations

import gzip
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

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(ROOT / "scripts/qualification/support"))
import cross_build
import check

pipeline = cross_build.pipeline
COMMIT = "1234abcd" * 5  # Test BUILD.txt identity, not a claimed build provenance.
ARCH = platform.machine()
SPEC = pipeline.TARGETS[ARCH]
OTHER, = pipeline.REQUIRED_TARGETS - {ARCH}
NO_DIFF = {"glibc_above_max": [], "unexpected_needed": [], "interpreter": None}


def components(version: str) -> tuple[int, ...]:
    return tuple(map(int, version.split(".")))


class ReleaseAbiTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        temp = tempfile.TemporaryDirectory(prefix="verify-", dir=HERE)
        cls.addClassCleanup(temp.cleanup)
        cls.work = Path(temp.name)
        cls.env = {"HOME": temp.name, "PASEO_HOME": temp.name, "TMPDIR": temp.name,
                   "PATH": os.environ.get("PATH", os.defpath), "LC_ALL": "C", "DEBUGINFOD_URLS": ""}
        # The shared debug output can be replaced by concurrent builds. Snapshot it once.
        sample = cls.work / "native"
        shutil.copyfile(SAMPLE, sample)
        cls.binary_sha = pipeline.sha256(sample)
        cls.package = cls.work / "sample.tar.gz"
        info = cross_build.make_archive(sample, ROOT, COMMIT, SPEC["triple"], cls.package)
        cls.archive_sha = info["sha256"]

        # Independent cross-check: versioned undefined imports, not check.py's Version needs parser.
        reference = subprocess.check_output(
            ["readelf", "-W", "-wN", "-l", "-d", "--dyn-syms", sample], env=cls.env,
            text=True, timeout=30)
        names = re.findall(r"\bUND\s+\S+@GLIBC_([0-9.]+)\b", reference)
        cls.versions = sorted(set(names), key=components)
        cls.needed = re.findall(r"Shared library: \[(.+?)\]", reference)
        cls.loader, = re.findall(r"Requesting program interpreter: (.+?)\]", reference)
        if not cls.versions or not cls.needed:
            raise ValueError("verification requires a dynamically linked native glibc ELF")
        cls.policy = {"max_glibc": cls.versions[-1], "interpreter": cls.loader,
                      "allowed_needed": cls.needed}
        cls.small = Path("/usr/bin/true")
        cls.small_package = cls.work / "small.tar.gz"
        cross_build.make_archive(cls.small, ROOT, COMMIT, SPEC["triple"], cls.small_package)

    def cli(self, code, *archives, baseline=None, no_tool=False):
        args = [sys.executable, "-B", HERE / "check.py"]
        if baseline is not None:
            path = self.work / "baseline.json"
            path.write_text(baseline if isinstance(baseline, str) else json.dumps(baseline), encoding="utf-8")
            args.extend(["--baseline", path])
        env = self.env if not no_tool else dict(self.env, PATH=str(self.work / "empty-path"))
        result = subprocess.run([*args, *archives], cwd=self.work, env=env, timeout=90,
                                text=True, capture_output=True)
        self.assertEqual(result.returncode, code, result.stderr or result.stdout)
        self.assertEqual(result.stderr, "")
        self.assertFalse(list(self.work.glob("release-abi-*")), "leaked extracted ELF")
        report = json.loads(result.stdout)
        self.assertEqual(set(report["targets"]), pipeline.REQUIRED_TARGETS)
        return report

    def native(self, code, baseline):
        report = self.cli(code, self.package, baseline=baseline)
        self.assertEqual(report["errors"], [])
        self.assertEqual(report["targets"][OTHER], {"status": "untested"})
        row = report["targets"][ARCH]
        self.assertEqual(row["archive_sha256"], self.archive_sha)
        self.assertEqual(row["binary_sha256"], self.binary_sha)
        self.assertEqual(row["source_commit"], COMMIT)
        self.assertEqual(row["triple"], SPEC["triple"])
        self.assertEqual(row["elf_machine"], SPEC["machine"])
        self.assertEqual(row["needed"], self.needed)
        self.assertEqual(row["interpreter"], self.loader)
        self.assertEqual(row["glibc_versions"], self.versions)
        self.assertEqual(row["max_glibc"], self.versions[-1])
        self.assertTrue(row["version_needs"].keys() <= set(self.needed))
        self.assertIn("GLIBC_" + self.versions[-1], sum(row["version_needs"].values(), []))
        return row

    def test_equal_threshold_and_untested_target(self):
        row = self.native(0, {ARCH: self.policy, OTHER: dict(self.policy, max_glibc="0.0")})
        self.assertEqual(row["status"], "pass")
        self.assertEqual(row["baseline"], self.policy)
        self.assertEqual(row["diff"], NO_DIFF)
        print(json.dumps({"tested": ARCH, "untested": OTHER, "binary_sha256": self.binary_sha,
                          "glibc_versions": self.versions, **self.policy}, sort_keys=True))

    def test_low_glibc(self):
        limit = "2.9" if components(self.versions[-1]) > (2, 9) else "0.0"
        expected = [v for v in self.versions if components(v) > components(limit)]
        row = self.native(1, {ARCH: dict(self.policy, max_glibc=limit)})
        self.assertEqual(row["status"], "incompatible")
        self.assertEqual(row["diff"], dict(NO_DIFF, glibc_above_max=expected))

    def test_dependency_and_interpreter_diff(self):
        policy = dict(self.policy, allowed_needed=self.needed[1:] + ["unused.so"], interpreter="/other/ld.so")
        row = self.native(1, {ARCH: policy})
        self.assertEqual(row["diff"], dict(NO_DIFF, unexpected_needed=self.needed[:1],
                                          interpreter={"expected": policy["interpreter"], "actual": self.loader}))

    def test_inventory_without_baseline(self):
        row = self.native(2, None)
        self.assertEqual(row["status"], "incomplete")
        self.assertIn("missing baseline", row["reason"])
        self.assertIsNone(row["baseline"])
        self.assertIsNone(row["diff"])

    def test_non_native_or_malformed_baseline(self):
        for baseline in ({OTHER: self.policy}, {ARCH: dict(self.policy, max_glibc="2.x")},
                         {ARCH: {"max_glibc": "2.39"}}, '{"aarch64": {}, "aarch64": {}}'):
            with self.subTest(baseline=baseline):
                report = self.cli(2, self.small_package, baseline=baseline)
                self.assertEqual(report["targets"][ARCH]["status"], "incomplete")
                self.assertIsNone(report["targets"][ARCH]["diff"])
                self.assertEqual(bool(report["errors"]), not isinstance(baseline, dict) or ARCH in baseline)

    def test_insufficient_version_evidence(self):
        # Negative samples only: remove section metadata or change version names, never e_machine.
        raw = self.small.read_bytes()
        stripped = bytearray(raw)
        struct.pack_into("<Q", stripped, 40, 0)
        struct.pack_into("<HHH", stripped, 58, 0, 0, 0)
        other = re.sub(rb"GLIBC_[0-9.]+", lambda m: b"GLIBCXX_" + b"9" * (len(m[0]) - 8), raw)
        unknown = re.sub(rb"GLIBC_[0-9.]+", lambda m: b"GLIBC_" + b"X" * (len(m[0]) - 6), raw, count=1)
        source, archive = self.work / "changed", self.work / "changed.tar.gz"
        for data, reason in ((stripped, "version needs"), (other, "no numeric GLIBC"),
                             (unknown, "uninterpreted GLIBC")):
            with self.subTest(reason=reason):
                source.write_bytes(data)
                cross_build.make_archive(source, ROOT, COMMIT, SPEC["triple"], archive)
                row = self.cli(2, archive, baseline={ARCH: self.policy})["targets"][ARCH]
                self.assertEqual(row["status"], "incomplete")
                self.assertIn(reason, row["reason"])
                self.assertIsNone(row["diff"])

    def test_wrong_triple_and_missing_tool(self):
        wrong = self.work / "wrong.tar.gz"
        cross_build.make_archive(self.small, ROOT, COMMIT, pipeline.TARGETS[OTHER]["triple"], wrong)
        row = self.cli(2, wrong, baseline={OTHER: self.policy})["targets"][OTHER]
        self.assertIn("machine", row["reason"])
        self.assertEqual(row["elf_machine"], SPEC["machine"])
        row = self.cli(2, self.small_package, baseline={ARCH: self.policy}, no_tool=True)["targets"][ARCH]
        self.assertIn("readelf", row["reason"])

    def test_invalid_archive_and_precedence(self):
        path = self.work / "bad.tar.gz"
        bad_policy = {ARCH: dict(self.policy, max_glibc="0.0")}
        data = self.small_package.read_bytes()
        for damaged in (data[:-1], data + gzip.compress(b"trailing data")):
            path.write_bytes(damaged)
            report = self.cli(2, self.small_package, path, baseline=bad_policy)
            self.assertTrue(report["errors"])
            self.assertEqual(report["targets"][ARCH]["status"], "incompatible")
        with tarfile.open(path, "w:gz") as tar:
            item = tarfile.TarInfo(pipeline.BINARY)
            item.type, item.linkname = tarfile.SYMTYPE, str(self.small)
            tar.addfile(item)
        self.assertIn("member type", self.cli(2, path)["errors"][0])
        report = self.cli(2, self.small_package, self.small_package, baseline=bad_policy)
        self.assertIn("duplicate", report["errors"][0])

    def test_numeric_versions(self):
        self.assertLess(check.version_key("2.2"), check.version_key("2.2.5"))
        self.assertLess(check.version_key("2.9"), check.version_key("2.10"))
        self.assertEqual(check.version_key("2.10.0"), check.version_key("2.10"))


if __name__ == "__main__":
    if len(sys.argv) < 2:
        sys.exit(__doc__)
    SAMPLE = Path(sys.argv.pop(1)).resolve(strict=True)
    unittest.main(verbosity=2)
