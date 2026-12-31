"""The downloads must match both producer jobs, even before admission."""
from copy import deepcopy
import hashlib
from itertools import combinations
import shutil
import tarfile
import unittest

from evidence import (ARCHES, ARTIFACTS, SUITES, GateError, canonical, check_package, check_full_ledger,
                      dependencies, package, read_record, seal_native, validate_downloads, validate_report)
from test_gate import GateFixture, admit, candidate_fixture, producer_needs
from wiring import load, verify_layout


class OutputTests(GateFixture):
    def test_public_report_identity_and_count_limits(self):
        identity = self.batch.identity(self.native, self.inputs / f"package-{self.native}" / package(self.native))
        for suite in SUITES:
            report = read_record(self.inputs / f"checks-{self.native}-{suite}/evidence.json")
            integer_attempt = dict(report, run_attempt=int(identity["run_attempt"]))
            self.assertEqual(validate_report(integer_attempt, suite, identity)["run_attempt"], identity["run_attempt"])
            for change in (dict(run_id=int(identity["run_id"])), dict(run_attempt=True), dict(error=None),
                           dict(total=2**31, passed=2**31), dict(passed=report["total"] - 1)):
                with self.subTest(suite=suite, change=change), self.assertRaises(GateError):
                    validate_report(report | change, suite, identity)

    def test_no_two_cells_can_use_the_same_raw_report(self):
        records = {key: read_record(self.inputs / key / ("build.json" if key.startswith("package-") else "evidence.json"))
                   for key in ARTIFACTS}
        checks = [key for key in records if key.startswith("checks-")]
        self.assertEqual(len({records[key]["report_sha256"] for key in checks}), 6)
        # Recompute both independent pins so neither a stale job output nor
        # the admission digest can mask a missing check for a reused report.
        for first, second in combinations(checks, 2):
            path = self.inputs / second / "evidence.json"
            changed = dict(records[second], report_sha256=records[first]["report_sha256"])
            path.write_text(canonical(changed) + "\n")
            digest = hashlib.sha256(canonical(records | {second: changed}).encode()).hexdigest()
            pins = producer_needs(self.inputs)
            for publish, needs in ((False, pins), (True, self.publisher(digest) | pins)):
                with self.subTest(first=first, second=second, publish=publish), self.assertRaisesRegex(
                        GateError, "reused raw report"):
                    admit(self.root, self.batch, needs, publish=publish)
            shutil.copyfile(self.fixture / second / path.name, path)
        self.assertFalse((self.root / "dist").exists())

    def test_matrix_output_routing(self):
        doc = load()
        for job, expected in self.needs.items():
            outputs = doc["jobs"][job]["outputs"]
            self.assertEqual(outputs.keys(), expected["outputs"].keys())
            for key in outputs:
                other = next(k for k in outputs if k != key)
                for replacement in (None, outputs[other]):
                    changed = deepcopy(doc)
                    current = changed["jobs"][job]["outputs"]
                    if replacement is None:
                        del current[key]
                    else:
                        current[key] = replacement
                    with self.subTest(job=job, key=key, to=replacement), self.assertRaisesRegex(GateError, "matrix outputs"):
                        verify_layout(changed)

    def test_every_matrix_output_at_both_boundaries(self):
        for job, expected in self.needs.items():
            outputs = expected["outputs"]
            for key in outputs:
                other = next(k for k in outputs if k != key)
                for change in ("missing", "blank", "duplicate", "swap", "wrong", "extra"):
                    for publish in (False, True):
                        needs = deepcopy(self.publisher("f" * 64) if publish else self.needs)
                        pins = needs[job]["outputs"]
                        if change == "missing":
                            del pins[key]
                        elif change == "blank":
                            pins[key] = ""
                        elif change == "duplicate":
                            pins[key] = pins[other]
                        elif change == "swap":
                            pins[key], pins[other] = pins[other], pins[key]
                        elif change == "wrong":
                            pins[key] = "0" * 64
                        else:
                            pins[key + "_old"] = "0" * 64
                        with self.subTest(key=key, change=change, publish=publish), self.assertRaisesRegex(
                                GateError, "job outputs|duplicate digest|differs from (build|qualification) output"):
                            admit(self.root, self.batch, needs, publish=publish)
        self.assertFalse((self.root / "dist").exists())

    def test_coordinated_replacement_before_admission(self):
        # Keep a valid archive with the same SHA, ELF and target. Rewrite the
        # downloaded sidecars too, including every suite's archive digest.
        for arch in ARCHES:
            root = self.root / arch
            inputs = self.downloads(root)
            folder = inputs / f"package-{arch}"
            original = read_record(folder / "build.json")
            target = original["target"]
            build = f"Source commit: {self.batch.sha}\nTarget: {target}\nRef: v1.0.0\n".encode()
            with tarfile.open(folder / package(arch)) as bundle:
                binary = bundle.extractfile("rust-paseo").read()
            candidate_fixture(folder, arch, binary, build)
            changed = self.batch.identity(arch, folder / package(arch))
            self.assertNotEqual(original["archive_sha256"], changed["archive_sha256"])
            for path in [folder / "build.json", *(inputs / f"checks-{arch}-{s}/evidence.json" for s in SUITES)]:
                path.write_text(canonical(read_record(path) | changed) + "\n")
            records = {key: read_record(inputs / key / ("build.json" if key.startswith("package-") else "evidence.json"))
                       for key in ARTIFACTS}
            digest = hashlib.sha256(canonical(records).encode()).hexdigest()
            for publish, needs in ((False, self.needs), (True, self.publisher(digest))):
                with self.subTest(arch=arch, publish=publish), self.assertRaisesRegex(GateError, "differs from build output"):
                    admit(root, self.batch, needs, publish=publish)
                self.assertFalse((root / "dist").exists())
            # Even consistent producer and admission outputs cannot turn a
            # package built for another ref into this run's candidate.
            pins = producer_needs(inputs)
            for publish, needs in ((False, pins), (True, self.publisher(digest) | pins)):
                with self.subTest(arch=arch, publish=publish), self.assertRaisesRegex(GateError, "BUILD.txt"):
                    admit(root, self.batch, needs, publish=publish)
                self.assertFalse((root / "dist").exists())

    def test_candidate_resources_and_modes_survive_independent_receipt_checks(self):
        faults = [{"changed": name} for name in ("LICENSE", "NOTICE")]
        faults += [{"wrong_mode": name} for name in ("rust-paseo", "BUILD.txt", "LICENSE", "NOTICE")]
        for arch in ARCHES:
            folder = self.inputs / f"package-{arch}"
            with tarfile.open(folder / package(arch)) as bundle:
                binary = bundle.extractfile("rust-paseo").read()
                build = bundle.extractfile("BUILD.txt").read()
            for fault in faults:
                with self.subTest(arch=arch, fault=fault):
                    candidate_fixture(folder, arch, binary, build, **fault)
                    reason = "member type or mode" if "wrong_mode" in fault else "invalid candidate " + fault["changed"]
                    receipt = folder / "build.json"
                    receipt.unlink()
                    if arch == self.native:
                        with self.assertRaisesRegex(GateError, reason):
                            seal_native(folder, arch, self.batch, self.local_metadata, self.pins[folder.name])
                        self.assertFalse(receipt.exists())
                    # Recompute all test pins to isolate the candidate member
                    # check from ordinary checksum or admission mismatches.
                    identity = self.batch.identity(arch, folder / package(arch))
                    original = read_record(self.fixture / folder.name / "build.json")
                    receipt.write_text(canonical(original | identity))
                    for suite in SUITES:
                        path = self.inputs / f"checks-{arch}-{suite}/evidence.json"
                        path.write_text(canonical(read_record(path) | identity))
                    records = {key: read_record(self.inputs / key / ("build.json" if key.startswith("package-")
                                                                     else "evidence.json")) for key in ARTIFACTS}
                    digest = hashlib.sha256(canonical(records).encode()).hexdigest()
                    pins = producer_needs(self.inputs)
                    for publish, needs in ((False, pins), (True, self.publisher(digest) | pins)):
                        with self.assertRaisesRegex(GateError, reason):
                            admit(self.root, self.batch, needs, publish=publish)
                    self.assertFalse((self.root / "dist").exists())
            # Keep the first architecture valid when checking the second.
            shutil.copytree(self.fixture, self.inputs, dirs_exist_ok=True)

    def test_changed_bytes_with_identical_report_fields(self):
        for key in ARTIFACTS:
            receipt = key.startswith("package-")
            path = self.inputs / key / ("build.json" if receipt else "evidence.json")
            original = path.read_bytes()
            path.write_bytes(original + b"\n")
            reason = "differs from build output" if receipt else "differs from qualification output"
            for publish, needs in ((False, self.needs), (True, self.publisher("f" * 64))):
                with self.subTest(key=key, publish=publish), self.assertRaisesRegex(GateError, reason):
                    admit(self.root, self.batch, needs, publish=publish)
            path.write_bytes(original)
        self.assertFalse((self.root / "dist").exists())


if __name__ == "__main__":
    unittest.main(verbosity=2, buffer=True)
