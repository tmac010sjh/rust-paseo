#!/usr/bin/env python3
"""Offline end-to-end tests of release comparison; no compilation or execution of ELFs."""
from __future__ import annotations

import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import random
import shutil
import struct
import subprocess
import sys
import tarfile
import tempfile
import time
import unittest
import zlib

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
sys.path.insert(0, str(ROOT / "scripts/qualification/support"))
import cross_build
import compare

pipeline = cross_build.pipeline
COMMIT = "abc123ef" * 5
MANIFEST = "release-manifest.json"
ARM, X86 = "aarch64", "x86_64"


def elf_sample(machine: int) -> bytes:
    """Sectionless ELF64 test data with one load segment, not a compiled CLI."""
    payload = random.Random(machine).randbytes(300_000)
    size = 64 + 56 + len(payload)
    header = struct.pack("<16sHHIQQQIHHHHHH", b"\x7fELF\x02\x01\x01", 2, machine, 1,
                         0x400078, 64, 0, 0, 64, 56, 1, 0, 0, 0)
    segment = struct.pack("<IIQQQQQQ", 1, 5, 0, 0x400000, 0x400000, size, size, 4096)
    return header + segment + payload


def packages(directory: Path) -> dict[str, Path]:
    return {target: directory / f"rust-paseo-{target}.tar.gz" for target in (ARM, X86)}


def pack(work: Path, input_time: int, commit: str = COMMIT) -> Path:
    snapshot = work / "source"
    snapshot.mkdir(parents=True)
    for name in ("LICENSE", "NOTICE"):
        shutil.copyfile(ROOT / name, snapshot / name)
        os.utime(snapshot / name, (input_time, input_time))
    release = work / "release"
    archives = packages(release)
    for target, path in archives.items():
        spec = pipeline.TARGETS[target]
        binary = work / target / pipeline.BINARY
        binary.parent.mkdir()
        binary.write_bytes(elf_sample(spec["machine"]))
        binary.chmod(0o755)
        os.utime(binary, (input_time, input_time))
        cross_build.make_archive(binary, snapshot, commit, spec["triple"], path)
    pipeline.make_manifest(commit, archives, release / MANIFEST)
    return release


def vary(path: Path, *, flip=None, mode=0o755, reverse=False, mtime=0, owner=0,
         padding=0, level=9, rename=False) -> None:
    """Change selected fields only, preserving the real packager's gzip timestamp."""
    original = path.read_bytes()
    header_end = original.index(b"\0", 10) + 1 if original[3] & 8 else 10
    header = original[:header_end]
    if rename:
        header = header[:3] + bytes([header[3] | 8]) + header[4:10] + b"other.tar\0"
    output = io.BytesIO()
    with (tarfile.open(fileobj=io.BytesIO(original), mode="r:gz") as source,
          tarfile.open(fileobj=output, mode="w", format=tarfile.PAX_FORMAT) as dest):
        entries = source.getmembers()
        if reverse:
            entries.reverse()
        for entry in entries:
            data = source.extractfile(entry).read()
            if entry.name == flip:
                data = data[:-1] + bytes([data[-1] ^ 1])
            if entry.name == pipeline.BINARY:
                entry.mode = mode
            if entry.name == "NOTICE":
                entry.mtime = mtime
            if entry.name == "LICENSE":
                entry.uid = owner
            dest.addfile(entry, io.BytesIO(data))
    tar = output.getvalue() + bytes(padding)
    trailer = struct.pack("<II", zlib.crc32(tar), len(tar))
    path.write_bytes(header + zlib.compress(tar, level, wbits=-15) + trailer)


class ReleaseReproTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.root = Path(tempfile.mkdtemp(prefix="release-repro-", dir=ROOT))
        cls.addClassCleanup(shutil.rmtree, cls.root)
        cls.home = cls.root / "home"
        cls.home.mkdir()
        for key, value in (("HOME", cls.home), ("TMPDIR", cls.root)):
            if key in os.environ:
                cls.addClassCleanup(os.environ.__setitem__, key, os.environ[key])
            else:
                cls.addClassCleanup(os.environ.pop, key)
            os.environ[key] = str(value)
        cls.addClassCleanup(setattr, tempfile, "tempdir", tempfile.tempdir)
        tempfile.tempdir = str(cls.root)
        cls.first = pack(cls.root / "build-a", 1_600_000_000)

    def setUp(self):
        self.other = shutil.copytree(self.first, self.root / self._testMethodName)

    def cli(self, after, status):
        run = subprocess.run([sys.executable, "-B", HERE / "compare.py", self.first / MANIFEST, after],
                             cwd=self.home, text=True, capture_output=True, timeout=30, check=False)
        self.assertEqual(run.returncode, status, run.stderr or run.stdout[:500])
        if status == 2:
            self.assertFalse(run.stdout)
            self.assertIn("cannot compare releases:", run.stderr)
            self.assertNotIn("Traceback", run.stderr)
            return
        self.assertFalse(run.stderr)
        self.assertNotIn(str(self.root), run.stdout)
        report = json.loads(run.stdout)
        self.assertEqual(report["report_version"], 1)
        self.assertEqual(report["source_commit"], COMMIT)
        self.assertEqual(set(report["targets"]), {ARM, X86})
        for target, item in report["targets"].items():
            self.assertEqual(item["triple"], pipeline.TARGETS[target]["triple"])
        self.assertEqual(report["archive_equal"], status == 0)
        return report

    def test_real_repack(self):
        # Real clock, distinct source, binary and output paths, same basenames.
        time.sleep(1.05)
        second = pack(self.root / "different" / "build-b", 1_700_000_000)
        # The comparison CLI validates both manifests against the packages first.
        report = self.cli(second, 0)
        self.assertEqual((self.first / MANIFEST).read_bytes(), (second / MANIFEST).read_bytes())
        self.assertTrue(report["content_equal"] and report["tar_equal"])
        for target, result in report["targets"].items():
            self.assertEqual(result["differences"], {})
            self.assertEqual(result["before"], result["after"])
            a, b = (packages(directory)[target].read_bytes() for directory in (self.first, second))
            self.assertEqual(a, b)
            data = result["before"]
            self.assertEqual(data["archive_sha256"], hashlib.sha256(a).hexdigest())
            self.assertEqual(data["archive_size_bytes"], len(a))
            self.assertEqual(data["gzip_header"]["mtime"], 0)
            self.assertFalse(data["gzip_header"]["flags"] & 8)  # no FNAME
            self.assertEqual(data["tar_sha256"], hashlib.sha256(gzip.decompress(a)).hexdigest())
            self.assertEqual(data["order"], [pipeline.BINARY, "BUILD.txt", "LICENSE", "NOTICE"])
            for name, item in data["members"].items():
                self.assertEqual(item["mode"], "0755" if name == pipeline.BINARY else "0644")
                self.assertEqual(item["time"], {"mtime": "0"})
            print(f"{target}: byte-identical packages ({len(a)} bytes, sha256={data['archive_sha256']})")

    def test_gzip_mtime_only(self):
        # Reproduce the former clock drift without recompressing the tar stream.
        timestamp = 1_700_000_000
        archives = packages(self.other)
        for path in archives.values():
            with path.open("r+b") as stream:
                stream.seek(4)
                stream.write(struct.pack("<I", timestamp))
        self.cli(self.other, 2)  # stale manifest
        pipeline.make_manifest(COMMIT, archives, self.other / MANIFEST)
        report = self.cli(self.other, 1)
        self.assertTrue(report["content_equal"] and report["tar_equal"])
        for target, result in report["targets"].items():
            self.assertEqual(result["differences"], {"gzip_header": ["mtime"]})
            self.assertEqual(result["after"]["gzip_header"]["mtime"], timestamp)
            a, b = (packages(directory)[target].read_bytes() for directory in (self.first, self.other))
            self.assertNotEqual(a[4:8], b[4:8])
            self.assertEqual(a[:4] + a[8:], b[:4] + b[8:])
            self.assertEqual(gzip.decompress(a), gzip.decompress(b))

    def test_pair_by_target_not_manifest_order_or_path(self):
        manifest = self.other / MANIFEST
        data = json.loads(manifest.read_text())
        data["artifacts"].reverse()
        for index, item in enumerate(data["artifacts"]):
            renamed = f"copy-{index}.tar.gz"
            (self.other / item["archive"]).rename(self.other / renamed)
            item["archive"] = renamed
        manifest.write_text(json.dumps(data))
        report = self.cli(manifest, 0)
        self.assertEqual(report, self.cli(self.first, 0))
        for result in report["targets"].values():
            self.assertEqual(result["differences"], {})
            self.assertEqual(result["before"], result["after"])

    def test_controlled_differences(self):
        # Adding a filename now also sets the previously absent FNAME flag.
        filename_fields = ["filename_sha256", "flags"]
        cases = [
            ({"flip": pipeline.BINARY}, {"content": [pipeline.BINARY]}),
            ({"flip": "NOTICE"}, {"content": ["NOTICE"]}),
            ({"mode": 0o751}, {"permissions": [pipeline.BINARY]}),
            ({"reverse": True}, {"order": True}),
            ({"mtime": 42}, {"time": ["NOTICE"]}),
            ({"owner": 42}, {"metadata": ["LICENSE"]}),
            ({"padding": 512}, {"tar_encoding": True}),
            ({"level": 0}, {"compression": True}),
            ({"rename": True}, {"gzip_header": filename_fields}),
            ({"rename": True, "level": 0}, {"gzip_header": filename_fields, "compression": True}),
            ({"flip": "LICENSE", "mode": 0o750, "reverse": True, "mtime": 12.5, "rename": True},
             {"content": ["LICENSE"], "permissions": [pipeline.BINARY], "order": True,
              "time": ["NOTICE"], "gzip_header": filename_fields}),
        ]
        archives = packages(self.other)
        for options, expected in cases:
            with self.subTest(options=options):
                shutil.copyfile(packages(self.first)[X86], archives[X86])
                vary(archives[X86], **options)
                pipeline.make_manifest(COMMIT, archives, self.other / MANIFEST)
                report = self.cli(self.other, 1)
                self.assertEqual(report["targets"][ARM]["differences"], {})
                self.assertTrue(report["targets"][ARM]["archive_equal"])
                self.assertEqual(report["targets"][X86]["differences"], expected)
                self.assertFalse(report["targets"][X86]["archive_equal"])
                self.assertEqual(report["content_equal"], "content" not in expected)
                self.assertEqual(report["tar_equal"], set(expected) <= {"gzip_header", "compression"})

    def test_optional_gzip_fields(self):
        archives = packages(self.other)
        raw = archives[ARM].read_bytes()
        # Insert FEXTRA, FNAME, FCOMMENT and FHCRC before the deflate stream.
        header = raw[:3] + bytes([raw[3] | 0x1e]) + raw[4:10]
        header += b"\x06\x00XY\x02\x00ok" + b"test.tar\0test comment\0"
        header += struct.pack("<H", zlib.crc32(header) & 0xffff)
        archives[ARM].write_bytes(header + raw[10:])
        pipeline.make_manifest(COMMIT, archives, self.other / MANIFEST)
        report = self.cli(self.other, 1)
        self.assertTrue(report["tar_equal"])
        self.assertEqual(report["targets"][ARM]["differences"], {
            "gzip_header": ["comment_sha256", "crc16", "extra_sha256", "filename_sha256", "flags"]})
        self.assertEqual(report["targets"][X86]["differences"], {})

    def test_replacement_between_validation_and_inspection(self):
        _, validated = compare.release(self.other)
        archives = packages(self.other)
        vary(archives[ARM], flip="NOTICE")
        pipeline.make_manifest(COMMIT, archives, self.other / MANIFEST)
        with self.assertRaisesRegex(ValueError, "archive changed"):
            compare.inspect(validated[ARM])

    def test_invalid_or_unrelated_releases(self):
        manifest = self.other / MANIFEST
        original = manifest.read_text()
        for fault in ("missing", "duplicate", "triple", "checksum"):
            with self.subTest(fault=fault):
                data = json.loads(original)
                entries = data["artifacts"]
                if fault == "missing":
                    entries.pop()
                elif fault == "duplicate":
                    entries[1] = entries[0]
                elif fault == "triple":
                    entries[1]["triple"] = entries[0]["triple"]
                else:
                    entries[1]["sha256"] = "0" * 64
                manifest.write_text(json.dumps(data))
                self.cli(manifest, 2)
        # Update the checksum so failure must come from inspecting the second package.
        path = packages(self.other)[X86]
        truncated = path.read_bytes()[:-4]
        vary(path, mode=0o644)
        for payload in (path.read_bytes(), truncated):
            path.write_bytes(payload)
            data = json.loads(original)
            data["artifacts"][1]["sha256"] = hashlib.sha256(payload).hexdigest()
            manifest.write_text(json.dumps(data))
            self.cli(self.other, 2)
        self.cli(pack(self.root / "another-commit", 1_700_000_000, "f" * 40), 2)


if __name__ == "__main__":
    unittest.main(verbosity=2)
