#!/usr/bin/env python3
"""Offline cross-platform release manifest and atomic installation regressions."""
from __future__ import annotations

import concurrent.futures
import gzip
import hashlib
import importlib.util
import io
import json
import os
from pathlib import Path
import shutil
import struct
import subprocess
import sys
import tarfile
import tempfile
import threading
import unittest
from unittest import mock

PIPELINE_PATH = Path(__file__).parents[1] / "release/pipeline.py"
SPEC = importlib.util.spec_from_file_location("release_pipeline", PIPELINE_PATH)
pipeline = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(pipeline)


def make_elf(path: Path, version: str, *, stripped: bool = False) -> bytes:
    source = (
        "#include <stdio.h>\n#include <string.h>\n"
        "int main(int n,char **v) { if(n>1 && !strcmp(v[1],\"--help\")) "
        "puts(\"Usage: rust-paseo\"); else "
        f"puts(\"rust-paseo {version}\"); return 0; }}\n"
    )
    subprocess.run(["cc", "-x", "c", "-o", str(path), "-"], input=source,
                   text=True, capture_output=True, check=True, timeout=30)
    if stripped:
        subprocess.run(["strip", "--strip-all", str(path)], check=True, capture_output=True, timeout=30)
    return path.read_bytes()


def artifact(root: Path, *, target: str, binary: bytes, commit: str, name: str | None = None,
             build: bytes | None = None, extra: tuple[str, bytes] | None = None) -> dict:
    name = name or f"rust-paseo-{target}.tar.gz"
    triple = pipeline.TARGETS[target]["triple"]
    build = build if build is not None else f"Source commit: {commit}\nTarget: {triple}\n".encode()
    path = root / name
    members = [(pipeline.BINARY, binary, 0o755), ("BUILD.txt", build, 0o644),
               ("LICENSE", b"fixture license\n", 0o644), ("NOTICE", b"fixture notice\n", 0o644)]
    if extra:
        members.append((extra[0], extra[1], 0o644))
    with tarfile.open(path, "w:gz") as archive:
        for member_name, payload, mode in members:
            info = tarfile.TarInfo(member_name)
            info.size, info.mode = len(payload), mode
            archive.addfile(info, io.BytesIO(payload))
    return {"target": target, "triple": triple, "archive": name, "binary": pipeline.BINARY,
            "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}


def write_manifest(root: Path, entries: list[dict], commit: str = "a" * 40) -> Path:
    path = root / "release-manifest.json"
    path.write_text(json.dumps({"version": 1, "source_commit": commit, "artifacts": entries}), encoding="utf-8")
    return path


class ReleasePipelineTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.fixtures = tempfile.TemporaryDirectory(prefix="paseo-release-pipeline-fixtures-")
        root = Path(cls.fixtures.name)
        native = make_elf(root / "cli", "1")
        native_next = make_elf(root / "cli-next", "2")
        native_stripped = make_elf(root / "cli-stripped", "3", stripped=True)
        native_machine = 183 if pipeline.platform.machine() == "aarch64" else 62
        arm = bytearray(native)
        x86 = bytearray(native)
        struct.pack_into("<H", arm, 18, pipeline.TARGETS["aarch64"]["machine"])
        struct.pack_into("<H", x86, 18, pipeline.TARGETS["x86_64"]["machine"])
        # Use real host-executable fixtures for deploy/CLI tests, and separate
        # machine-tagged copies to validate the other architecture offline.
        cls.binary = native
        cls.binary_next = native_next
        cls.binary_stripped = native_stripped
        cls.arm_binary = native if native_machine == 183 else bytes(arm)
        cls.x86_binary = native if native_machine == 62 else bytes(x86)
        stripped_x86 = bytearray(native_stripped)
        struct.pack_into("<H", stripped_x86, 18, pipeline.TARGETS["x86_64"]["machine"])
        cls.stripped_x86 = native_stripped if native_machine == 62 else bytes(stripped_x86)
        cls.native_target = "aarch64" if native_machine == 183 else "x86_64"

    @classmethod
    def tearDownClass(cls):
        cls.fixtures.cleanup()

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="paseo-release-pipeline-")
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.commit = "a" * 40

    def valid_manifest(self, *, arm: bytes | None = None, x86: bytes | None = None) -> Path:
        return write_manifest(self.root, [
            artifact(self.root, target="aarch64", binary=arm or self.arm_binary, commit=self.commit),
            artifact(self.root, target="x86_64", binary=x86 or self.x86_binary, commit=self.commit),
        ], self.commit)

    def test_archive_audit_opens_each_archive_once_for_validate_and_manifest(self):
        manifest_path = self.valid_manifest()
        manifest_entries = json.loads(manifest_path.read_text())["artifacts"]
        paths = [self.root / entry["archive"] for entry in manifest_entries]
        targets = {entry["target"]: self.root / entry["archive"] for entry in manifest_entries}
        original_open = Path.open
        opened = []

        def counted_open(path, *args, **kwargs):
            if path in paths:
                opened.append(path)
            return original_open(path, *args, **kwargs)

        with mock.patch.object(Path, "open", counted_open):
            pipeline.validate_release(manifest_path)
        self.assertEqual(opened, paths)

        opened.clear()
        output = self.root / "generated-manifest.json"
        with mock.patch.object(Path, "open", counted_open):
            made = pipeline.make_manifest(self.commit, targets, output)
        self.assertEqual(len(opened), 2)
        self.assertCountEqual(opened, paths)
        for entry in made["artifacts"]:
            expected = hashlib.sha256((self.root / entry["archive"]).read_bytes()).hexdigest()
            self.assertEqual(entry["sha256"], expected)

    def test_audit_rejects_truncated_crc_and_trailing_bytes_and_manifest_is_atomic(self):
        good_arm = artifact(self.root, target="aarch64", binary=self.arm_binary, commit=self.commit)
        original_x86 = artifact(self.root, target="x86_64", binary=self.x86_binary, commit=self.commit)
        original_path = self.root / original_x86["archive"]
        good_bytes = original_path.read_bytes()
        unpacked = gzip.decompress(good_bytes)
        with tarfile.open(fileobj=io.BytesIO(unpacked), mode="r:") as tar:
            members = tar.getmembers()
            last_data_end = max(member.offset_data + ((member.size + 511) // 512) * 512
                                for member in members)
        cases = {
            "truncated": good_bytes[:-5],
            "crc": good_bytes[:-8] + bytes([good_bytes[-8] ^ 1]) + good_bytes[-7:],
            "missing-tar-end": gzip.compress(unpacked[:last_data_end]),
            "tar-trailing": gzip.compress(unpacked + b"unexpected tar suffix"),
            "trailing": good_bytes + b"not-gzip-trailer",
        }
        for name, damaged in cases.items():
            with self.subTest(case=name):
                archive_path = self.root / f"{name}.tar.gz"
                archive_path.write_bytes(damaged)
                entry = {**original_x86, "archive": archive_path.name,
                         "sha256": hashlib.sha256(damaged).hexdigest()}
                path = write_manifest(self.root, [good_arm, entry], self.commit)
                with self.assertRaises(pipeline.PipelineError):
                    pipeline.validate_release(path)
                output = self.root / f"{name}-manifest.json"
                output.write_text("existing manifest must survive\n")
                with self.assertRaises(pipeline.PipelineError):
                    pipeline.make_manifest(self.commit, {"aarch64": self.root / good_arm["archive"],
                                                         "x86_64": archive_path}, output)
                self.assertEqual(output.read_text(), "existing manifest must survive\n")
                self.assertFalse(list(self.root.glob(f".{output.name}.*.tmp")))

    def test_valid_manifest_checks_both_target_triples_hashes_and_elf_machines(self):
        manifest_path = self.valid_manifest()
        manifest, entries = pipeline.validate_release(manifest_path)
        self.assertEqual(manifest["source_commit"], self.commit)
        self.assertEqual({entry["target"] for entry in entries}, {"aarch64", "x86_64"})
        self.assertEqual({entry["inspection"]["elf_machine"] for entry in entries}, {62, 183})
        self.assertTrue(all(entry["inspection"]["binary_size_bytes"] > 0 for entry in entries))

    def test_rejects_missing_duplicate_unsupported_and_mismatched_targets(self):
        arm = artifact(self.root, target="aarch64", binary=self.arm_binary, commit=self.commit)
        x86 = artifact(self.root, target="x86_64", binary=self.x86_binary, commit=self.commit)
        cases = [
            [arm], [arm, arm],
            [arm, {**x86, "target": "riscv64"}],
            [arm, {**x86, "binary": "other-cli"}],
            [arm, {**x86, "triple": "x86_64-unknown-linux-musl"}],
            [arm, {**x86, "archive": "../escape.tar.gz"}],
            [arm, {**x86, "archive": "/tmp/escape.tar.gz"}],
            [arm, {**x86, "archive": arm["archive"]}],
            [arm, {**x86, "sha256": "0" * 64}],
        ]
        for entries in cases:
            with self.subTest(entries=entries):
                path = write_manifest(self.root, entries, self.commit)
                with self.assertRaises(pipeline.PipelineError):
                    pipeline.validate_release(path)

    def test_rejects_wrong_commit_and_bad_architecture_or_package_members(self):
        wrong_build = artifact(self.root, target="x86_64", binary=self.x86_binary, commit=self.commit,
                               name="wrong-build.tar.gz", build=b"Source commit: other\nTarget: x86_64-unknown-linux-gnu\n")
        arm_as_x86 = bytearray(self.x86_binary)
        struct.pack_into("<H", arm_as_x86, 18, 183)
        wrong_arch = artifact(self.root, target="x86_64", binary=bytes(arm_as_x86), commit=self.commit,
                              name="wrong-arch.tar.gz")
        extra = artifact(self.root, target="x86_64", binary=self.x86_binary, commit=self.commit,
                         name="extra.tar.gz", extra=("payload", b"unexpected"))
        good_arm = artifact(self.root, target="aarch64", binary=self.arm_binary, commit=self.commit)
        for bad in (wrong_build, wrong_arch, extra):
            with self.subTest(archive=bad["archive"]):
                manifest_path = write_manifest(self.root, [good_arm, bad], self.commit)
                with self.assertRaises(pipeline.PipelineError):
                    pipeline.validate_release(manifest_path)

    def test_manifest_generation_rejects_ambiguous_inputs_without_overwriting_archives(self):
        manifest = self.valid_manifest()
        paths = {item["target"]: self.root / item["archive"]
                 for item in json.loads(manifest.read_text())["artifacts"]}
        alias = self.root / "alias.tar.gz"
        alias.symlink_to(paths["aarch64"])
        original = {p: p.read_bytes() for p in [manifest, *paths.values()]}
        for inputs, output in [({"aarch64": paths["aarch64"]}, manifest),
                               ({**paths, "other": paths["x86_64"]}, manifest),
                               ({**paths, "aarch64": alias}, manifest),
                               (paths, alias), (paths, paths["x86_64"])]:
            with self.subTest(inputs=inputs, output=output):
                with self.assertRaises(pipeline.PipelineError):
                    pipeline.make_manifest(self.commit, inputs, output)
                self.assertEqual({p: p.read_bytes() for p in original}, original)
                self.assertTrue(alias.is_symlink())

    def test_minimal_deployment_package_cannot_enter_dual_target_release(self):
        manifest = self.valid_manifest()
        entries = json.loads(manifest.read_text())["artifacts"]
        arm, x86 = (self.root / item["archive"] for item in entries)
        with tarfile.open(x86, "r:gz") as archive:
            minimal = [(archive.getmember(name), archive.extractfile(name).read())
                       for name in (pipeline.BINARY, "BUILD.txt")]
        with tarfile.open(x86, "w:gz") as archive:
            for info, payload in minimal:
                archive.addfile(info, io.BytesIO(payload))
        entries[1]["sha256"] = pipeline.sha256(x86)
        write_manifest(self.root, entries, self.commit)
        with self.assertRaisesRegex(pipeline.PipelineError, "LICENSE and NOTICE"):
            pipeline.make_manifest(self.commit, {"aarch64": arm, "x86_64": x86}, manifest)
        root = self.root / "deploy"
        with self.assertRaisesRegex(pipeline.PipelineError, "LICENSE and NOTICE"):
            pipeline.install_offline(manifest, root)
        self.assertFalse(root.exists())

    def test_preflight_rejects_nonregular_or_oversized_license_and_notice(self):
        arm = artifact(self.root, target="aarch64", binary=self.arm_binary, commit=self.commit)
        build = (f"Source commit: {self.commit}\n"
                 f"Target: {pipeline.TARGETS['x86_64']['triple']}\n").encode()
        cases = ("symlink-license", "hardlink-notice", "oversized-notice")
        for case in cases:
            archive_path = self.root / f"{case}.tar.gz"
            with tarfile.open(archive_path, "w:gz") as archive:
                for name, payload, mode in (
                    (pipeline.BINARY, self.x86_binary, 0o755),
                    ("BUILD.txt", build, 0o644),
                    ("LICENSE", b"license\n", 0o644),
                    ("NOTICE", b"notice\n", 0o644),
                ):
                    info = tarfile.TarInfo(name)
                    if case == "symlink-license" and name == "LICENSE":
                        info.type, info.linkname, info.size = tarfile.SYMTYPE, "NOTICE", 0
                        archive.addfile(info)
                    elif case == "hardlink-notice" and name == "NOTICE":
                        info.type, info.linkname, info.size = tarfile.LNKTYPE, "LICENSE", 0
                        archive.addfile(info)
                    else:
                        if case == "oversized-notice" and name == "NOTICE":
                            payload = b"n" * (1024 * 1024 + 1)
                        info.size, info.mode = len(payload), mode
                        archive.addfile(info, io.BytesIO(payload))
            bad = {"target": "x86_64", "triple": pipeline.TARGETS["x86_64"]["triple"],
                   "archive": archive_path.name, "binary": pipeline.BINARY,
                   "sha256": hashlib.sha256(archive_path.read_bytes()).hexdigest()}
            with self.subTest(case=case):
                with self.assertRaises(pipeline.PipelineError):
                    pipeline.validate_release(write_manifest(self.root, [arm, bad], self.commit))

    def test_preflight_rejects_oversized_build_metadata_before_manifest_creation(self):
        arm_path = self.root / "rust-paseo-linux-aarch64.tar.gz"
        x86_path = self.root / "rust-paseo-linux-x86_64.tar.gz"
        artifact(self.root, target="aarch64", binary=self.arm_binary, commit=self.commit,
                 name=arm_path.name)
        expected = (f"Source commit: {self.commit}\n"
                    f"Target: {pipeline.TARGETS['x86_64']['triple']}\n").encode()
        oversized = expected + b"x" * (4097 - len(expected))
        artifact(self.root, target="x86_64", binary=self.x86_binary, commit=self.commit,
                 name=x86_path.name, build=oversized)

        with self.assertRaisesRegex(pipeline.PipelineError, "member type, size"):
            pipeline.make_manifest(self.commit, {"aarch64": arm_path, "x86_64": x86_path},
                                   self.root / "release-manifest.json")
        self.assertFalse((self.root / "release-manifest.json").exists())

    def test_manifest_generation_consumes_real_release_archive_shape(self):
        arm_path = self.root / "rust-paseo-linux-aarch64.tar.gz"
        x86_path = self.root / "rust-paseo-linux-x86_64.tar.gz"
        for path, target, binary in ((arm_path, "aarch64", self.arm_binary),
                                     (x86_path, "x86_64", self.x86_binary)):
            payload = f"Source commit: {self.commit}\nTarget: {pipeline.TARGETS[target]['triple']}\nRef: refs/heads/main\n".encode()
            built = artifact(self.root, target=target, binary=binary, commit=self.commit,
                             name=path.name, build=payload)
            self.assertEqual(built["archive"], path.name)
        manifest_path = self.root / "release-manifest.json"
        command = subprocess.run([
            sys.executable, str(PIPELINE_PATH), "manifest", "--source-commit", self.commit,
            "--aarch64", str(arm_path), "--x86_64", str(x86_path), "--output", str(manifest_path),
        ], capture_output=True, text=True, check=True, timeout=30)
        made = json.loads(command.stdout)
        self.assertEqual(made["source_commit"], self.commit)
        self.assertEqual({entry["binary"] for entry in made["artifacts"]}, {pipeline.BINARY})
        _, entries = pipeline.validate_release(manifest_path)
        self.assertEqual(len(entries), 2)
        self.assertTrue(all(item["archive"] == item["path"].name for item in entries))

        # Exercise the same CLI consumer and report writer used by release.yml,
        # not just the Python helpers behind those commands.
        validated = subprocess.run([
            sys.executable, str(PIPELINE_PATH), "validate", str(manifest_path),
        ], capture_output=True, text=True, check=True, timeout=30)
        self.assertEqual(set(json.loads(validated.stdout)["targets"]), {"aarch64", "x86_64"})
        report_path = self.root / "BUILD_REPORT.json"
        reported = subprocess.run([
            sys.executable, str(PIPELINE_PATH), "report", str(manifest_path),
            "--output", str(report_path),
        ], capture_output=True, text=True, check=True, timeout=30)
        self.assertEqual({item["target"] for item in json.loads(reported.stdout)["artifacts"]},
                         {"aarch64", "x86_64"})
        report = json.loads(report_path.read_text(encoding="utf-8"))
        self.assertEqual(report["source_commit"], self.commit)
        self.assertTrue(all(item["binary_size_bytes"] > 0 for item in report["artifacts"]))

    def test_corrupt_second_package_blocks_before_any_install_or_entry_creation(self):
        manifest_path = self.valid_manifest()
        x86_entry = next(item for item in json.loads(manifest_path.read_text())["artifacts"]
                         if item["target"] == "x86_64")
        archive_path = self.root / x86_entry["archive"]
        archive_path.write_bytes(b"damaged archive")
        root = self.root / "isolated-install"
        with mock.patch.object(pipeline.deploy.Deployment, "install") as install:
            with self.assertRaises(pipeline.PipelineError):
                pipeline.install_offline(manifest_path, root)
            install.assert_not_called()
        self.assertFalse(root.exists())

    def test_preflight_rejects_corrupt_elf_section_tables_instead_of_reporting_stripped(self):
        section_offset = struct.unpack_from("<Q", self.x86_binary, 40)[0]
        count, names_index = struct.unpack_from("<HH", self.x86_binary, 60)
        names_header = section_offset + names_index * 64
        names_offset, names_size = struct.unpack_from("<QQ", self.x86_binary, names_header + 24)
        mutations = {
            "missing-table-offset": (40, "<Q", 0),
            "extended-count": (60, "<H", 0),
            "missing-name-index": (62, "<H", 0),
            "bad-name-index": (62, "<H", count),
            "extended-name-index": (62, "<H", 65535),
            "short-section-header": (58, "<H", 32),
            "table-outside-file": (40, "<Q", len(self.x86_binary)),
            "wrong-name-table-type": (names_header + 4, "<I", 1),
            "empty-name-table": (names_header + 32, "<Q", 0),
            "name-table-outside-file": (names_header + 24, "<Q", len(self.x86_binary)),
            "name-offset-outside-table": (section_offset + 64, "<I", names_size),
            "bad-first-name-delimiter": (names_offset, "<B", 65),
            "bad-last-name-delimiter": (names_offset + names_size - 1, "<B", 65),
        }
        for case, (offset, fmt, value) in mutations.items():
            with self.subTest(case=case):
                binary = bytearray(self.x86_binary)
                struct.pack_into(fmt, binary, offset, value)
                path = self.valid_manifest(x86=bytes(binary))
                with self.assertRaises(pipeline.PipelineError):
                    pipeline.build_tracking_report(path)
                install_root = self.root / "must-not-install"
                with self.assertRaises(pipeline.PipelineError):
                    pipeline.install_offline(path, install_root)
                self.assertFalse(install_root.exists())

    def test_preflight_rejects_elf_data_sections_beyond_file_but_allows_nobits(self):
        section_offset = struct.unpack_from("<Q", self.x86_binary, 40)[0]
        section_size, count = struct.unpack_from("<HH", self.x86_binary, 58)
        binary = bytearray(self.x86_binary)
        file_backed = None
        nobits = None
        for index in range(count):
            header = section_offset + index * section_size
            row = struct.unpack_from("<IIQQQQIIQQ", binary, header)
            section_type, size = row[1], row[5]
            if section_type == 8 and size:
                nobits = header
            elif section_type != 8 and size:
                file_backed = header
        self.assertIsNotNone(file_backed, "fixture needs a non-empty file-backed ELF section")
        self.assertIsNotNone(nobits, "fixture needs a non-empty SHT_NOBITS section")

        corrupted = bytearray(binary)
        struct.pack_into("<Q", corrupted, file_backed + 24, len(corrupted) + 1)
        path = self.valid_manifest(x86=bytes(corrupted))
        with self.assertRaises(pipeline.PipelineError):
            pipeline.validate_release(path)

        nobits_only = bytearray(binary)
        struct.pack_into("<Q", nobits_only, nobits + 24, len(nobits_only) + 4096)
        path = self.valid_manifest(x86=bytes(nobits_only))
        pipeline.validate_release(path)

    def test_consistent_sectionless_elf_is_still_accepted(self):

        binary = bytearray(self.x86_binary)
        struct.pack_into("<Q", binary, 40, 0)
        struct.pack_into("<HHH", binary, 58, 0, 0, 0)
        path = self.valid_manifest(x86=bytes(binary))
        report = pipeline.build_tracking_report(path)
        x86 = next(item for item in report["artifacts"] if item["target"] == "x86_64")
        self.assertFalse(x86["has_symbol_table"])
        self.assertFalse(x86["has_debug_sections"])

    def test_compressed_debug_section_names_are_not_reported_as_stripped(self):
        # Change only a section-name marker in a real stripped ELF; this tests
        # classification, not decompression or execution on another architecture.
        self.assertIn(b".comment\0", self.binary_stripped)
        binary = self.binary_stripped.replace(b".comment\0", b".zdebug_\0")
        path = self.root / "compressed-marker"
        path.write_bytes(binary)
        path.chmod(0o755)
        report = pipeline.inspect_binary(path, self.native_target)
        self.assertFalse(report["has_symbol_table"])
        self.assertTrue(report["has_debug_sections"])
        self.assertFalse(report["symbols_stripped"])
        subprocess.run([str(path), "--version"], check=True, capture_output=True, timeout=10)

    def test_tracking_report_records_sizes_symbol_stripping_and_baseline_deltas(self):
        manifest_path = self.valid_manifest(x86=self.x86_binary)
        first = pipeline.build_tracking_report(manifest_path)
        self.assertIsNone(first["baseline_source_commit"])
        self.assertTrue(all(item["binary_size_delta_bytes"] is None for item in first["artifacts"]))
        x86_report = next(item for item in first["artifacts"] if item["target"] == "x86_64")
        self.assertTrue(x86_report["has_symbol_table"])
        self.assertFalse(x86_report["symbols_stripped"])
        report_path = self.root / "previous.json"
        pipeline.write_report(report_path, first)
        next_manifest = write_manifest(self.root, [
            artifact(self.root, target="aarch64", binary=self.arm_binary, commit="b" * 40),
            artifact(self.root, target="x86_64", binary=self.stripped_x86, commit="b" * 40),
        ], "b" * 40)
        report = pipeline.build_tracking_report(next_manifest, report_path)
        current = next(item for item in report["artifacts"] if item["target"] == "x86_64")
        self.assertEqual(report["baseline_source_commit"], self.commit)
        self.assertTrue(current["symbols_stripped"])
        self.assertEqual(current["binary_size_delta_bytes"],
                         current["binary_size_bytes"] - x86_report["binary_size_bytes"])
        self.assertIsInstance(current["binary_size_delta_percent"], float)

    def test_offline_install_uses_one_manifest_snapshot_even_during_replacement(self):
        manifest = self.valid_manifest()
        replacement = self.root / "replacement.json"
        replacement.write_text(json.dumps({"source_commit": "b" * 40}))
        read_text = Path.read_text

        def read_then_publish(path, *args, **kwargs):
            data = read_text(path, *args, **kwargs)
            if path == manifest and replacement.exists():
                os.replace(replacement, manifest)
            return data

        root = self.root / "isolated-install"
        with mock.patch.object(Path, "read_text", read_then_publish):
            binary = pipeline.install_offline(manifest, root)
        self.assertFalse(replacement.exists())
        self.assertEqual(pipeline.sha256(binary), hashlib.sha256(self.binary).hexdigest())
        version, = (root / "versions").iterdir()
        self.assertTrue(version.name.startswith(self.commit + "-"))

    def test_offline_install_is_atomic_and_repeated_install_remains_runnable(self):
        manifest_path = self.valid_manifest()
        root = self.root / "isolated-install"
        binary = pipeline.install_offline(manifest_path, root)
        self.assertTrue(binary.is_file())
        self.assertEqual(os.readlink(root / "current"), "entry")
        self.assertIn("rust-paseo 1", subprocess.check_output([str(binary), "--version"], text=True))
        again = pipeline.install_offline(manifest_path, root)
        self.assertEqual(again, binary)
        self.assertEqual(os.readlink(root / "current"), "entry")

    def test_health_failure_during_offline_install_restores_previous_cli(self):
        manifest_path = self.valid_manifest()
        root = self.root / "isolated-install"
        binary = pipeline.install_offline(manifest_path, root)
        old_digest = pipeline.sha256(binary)
        next_manifest = write_manifest(self.root, [
            artifact(self.root, target="aarch64", binary=self.arm_binary, commit="b" * 40),
            artifact(self.root, target="x86_64", binary=self.stripped_x86, commit="b" * 40),
        ], "b" * 40)

        class FailFirstRestart:
            def __init__(self):
                self.calls = []

            def restart(self, candidate):
                self.calls.append(pipeline.sha256(candidate))
                if len(self.calls) == 1:
                    raise pipeline.deploy.DeployError("injected isolated health failure")

        service = FailFirstRestart()
        with self.assertRaises(pipeline.deploy.DeployError):
            pipeline.install_offline(next_manifest, root, service)
        self.assertEqual(pipeline.sha256(binary), old_digest)
        self.assertEqual(len(service.calls), 2)
        self.assertEqual(service.calls[-1], old_digest)
        self.assertIn("rust-paseo 1", subprocess.check_output([str(binary), "--version"], text=True))

    def test_parallel_cli_executes_during_atomic_offline_replacements_without_enoent(self):
        manifest_path = self.valid_manifest()
        root = self.root / "isolated-install"
        binary = pipeline.install_offline(manifest_path, root)
        begin = threading.Barrier(2)

        def readers():
            begin.wait(timeout=10)
            outputs = []
            for _ in range(160):
                result = subprocess.run([str(binary), "--version"], capture_output=True,
                                        text=True, check=True, timeout=10)
                outputs.append(result.stdout.strip())
            return outputs

        def installers():
            begin.wait(timeout=10)
            for index in range(4):
                candidate = self.binary if index % 2 == 0 else self.binary_next
                commit = "a" * 40 if index % 2 == 0 else "b" * 40
                archive = artifact(self.root, target=self.native_target, binary=candidate, commit=commit,
                                   name=f"switch-{index}.tar.gz")
                pipeline.deploy.Deployment(root).install(self.root / archive["archive"], archive["sha256"], commit)
            return 4

        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            read_future = pool.submit(readers)
            install_future = pool.submit(installers)
            outputs = read_future.result(timeout=90)
            self.assertEqual(install_future.result(timeout=90), 4)
        self.assertEqual(len(outputs), 160)
        self.assertTrue(all(value in {"rust-paseo 1", "rust-paseo 2"} for value in outputs))
        self.assertEqual(subprocess.run([str(binary), "--help"], capture_output=True, text=True,
                                        check=True, timeout=10).stdout.strip(), "Usage: rust-paseo")


if __name__ == "__main__":
    unittest.main()
