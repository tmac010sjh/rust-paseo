"""Check the exact files passed to the release helper, without executing it."""
from copy import deepcopy
import hashlib
import json
import shutil
import subprocess

from evidence import ARCHES, GateError, asset_digest, canonical, fingerprint, package, stage_release, validate_downloads
from full_plan import LOAD_GUARD, MANUAL_CASE, MANUAL_OWNER, MANUAL_SHARD, inventory_digest
from sources import HISTORY, INVENTORY
from test_gate import INTEROP_ENTRY, INTEROP_VARIANTS, GateFixture, action_source, producer_needs
from verify import write_asset_receipt
from wiring import load, verify_layout


class AssetTests(GateFixture):
    def setUp(self):
        super().setUp()
        _, self.digest = validate_downloads(self.root, self.batch, self.needs, publish=False)
        self.jobs = self.publisher(self.digest)
        self.records, digest = validate_downloads(self.root, self.batch, self.jobs, publish=True)
        self.pin = stage_release(self.root, self.batch, self.records, digest)
        self.dist = self.root / "dist"
        self.doc = load()
        verify_layout(self.doc)
        steps = self.doc["jobs"]["publish"]["steps"]
        self.recheck = steps[-2]["run"]
        self.sums = "sha256sum --strict -c SHA256SUMS"
        self.assertIn(self.sums, self.recheck)
        guard, helper = steps[-1]["run"].rstrip().rsplit("\n", 1)
        self.assertEqual(helper, "bash .github/scripts/publish-candidate.sh")
        self.guard = guard

    def run_guard(self, **changes):
        env = dict(self.env, **action_source(self.batch.sha), GITHUB_SHA=self.batch.sha,
                   GITHUB_ACTIONS="true", GITHUB_JOB="publish", GITHUB_RUN_ID=self.batch.run_id,
                   GITHUB_RUN_ATTEMPT=self.batch.run_attempt, PUBLISH_STATE="enabled", GH_TOKEN="",
                   RUNNER_TEMP=str(self.base), GATE_NEEDS=json.dumps(self.jobs), GATE_ASSETS=self.pin)
        # Run the real last-step guard without bash -e. Its own set -e must
        # prevent even a following successful command from being reached.
        result = subprocess.run(["bash", "-c", self.guard + "\necho reached-helper"], cwd=self.root,
                                env=env | changes, capture_output=True, text=True, timeout=15)
        self.assertEqual(list(self.base.glob("asset-check.*")), [])
        return result

    def refused(self, reason, **changes):
        result = self.run_guard(**changes)
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn(reason, result.stderr)
        self.assertNotIn("reached-helper", result.stdout)

    def test_last_guard_rejects_deleted_push_even_with_matching_receipts(self):
        self.refused("deleted or unconfirmed push ref", PUSH_DELETED="true")

    def test_admission_requires_a_fresh_receipt_even_with_a_matching_report(self):
        command = self.doc["jobs"]["admit"]["steps"][-1]["run"]
        output = self.base / "step-output"
        env = dict(self.env, **action_source(self.batch.sha), GITHUB_SHA=self.batch.sha, GITHUB_ACTIONS="true",
                   GITHUB_JOB="admit", GITHUB_RUN_ID=self.batch.run_id, GITHUB_RUN_ATTEMPT=self.batch.run_attempt,
                   RUNNER_TEMP=str(self.base), GATE_NEEDS=json.dumps(self.needs), GITHUB_OUTPUT=str(output))
        module = self.root / "scripts/qualification/gate/sources.py"
        original = module.read_text()
        line = f"evidence={self.digest}\n"
        for data, status in ((None, 0), ("", 0), ("evidence=short\n", 0), (line + "\n", 0),
                             (line.replace("=", "=\0"), 0), (f"evidence={self.pin}\n", 0), (line, 7)):
            with self.subTest(data=data, status=status):
                output.write_bytes(b"")
                fault = "" if data is None else f"Path(os.environ['GITHUB_OUTPUT']).write_text({data!r})"
                module.write_text(original + f"\n{fault}\nraise SystemExit({status})\n")
                result = subprocess.run(["bash", "-c", command], cwd=self.root, env=env, timeout=15,
                                        text=True, capture_output=True)
                self.assertEqual(result.returncode, status or 1, result.stderr)
                self.assertEqual(output.read_bytes(), b"")
                self.assertEqual(list(self.base.glob("admission.*")), [])
                if not status:
                    self.assertIn("Invalid admission receipt", result.stderr)

    def test_admission_output_matches_the_staged_records(self):
        # Only exercise the handoff after admit. The offline checkout is
        # intentionally missing public inputs and cannot qualify for release.
        command = self.doc["jobs"]["admit"]["steps"][-1]["run"]
        _, handoff = command.split("scripts/qualification/gate/verify.py admit\n")
        report = self.dist / "BUILD_REPORT.json"
        original = report.read_bytes()
        receipt = self.base / "receipt"
        output = self.base / "step-output"
        line = f"evidence={self.digest}\n".encode()
        receipt.write_bytes(line)

        def check(status):
            output.write_bytes(b"")
            result = subprocess.run(["bash", "-euo", "pipefail", "-c", handoff], cwd=self.root, timeout=5,
                                    capture_output=True, env=dict(self.env, receipt=receipt, GITHUB_OUTPUT=output,
                                                                  GATE_NEEDS=json.dumps(self.needs)))
            self.assertEqual(result.returncode, status, result.stderr)
            self.assertEqual(output.read_bytes(), b"" if status else line)
            self.assertNotIn(b"private fixture", result.stdout + result.stderr)

        check(0)
        for changed in (b"", original * 2, original.replace(self.digest.encode(), self.pin.encode()),
                        original.replace(self.batch.sha.encode(), b"0" * 40)):
            with self.subTest(size=len(changed)):
                report.write_bytes(changed)
                check(1)
        for key in ("qualification", "records", "failed", "run_attempt"):
            with self.subTest(duplicate=key):
                token = f'"{key}":'.encode()
                self.assertIn(token, original)
                report.write_bytes(original.replace(token, token + b' "private fixture", ' + token, 1))
                check(1)
        # A rewritten summary and matching receipt must still match the
        # producer outputs from this attempt, including both build records.
        for name in [*self.records, "missing"]:
            with self.subTest(replaced=name):
                document = json.loads(original)
                records = document["qualification"]["records"]
                if name == "missing":
                    records["other"] = records.pop("checks-aarch64-load")
                else:
                    records[name]["run_attempt"] = "1"
                digest = hashlib.sha256(canonical(records).encode()).hexdigest()
                document["qualification"]["evidence_sha256"] = digest
                report.write_text(json.dumps(document))
                receipt.write_text(f"evidence={digest}\n")
                check(1)
        report.write_bytes(original)
        receipt.write_bytes(line)
        check(0)
        for path in (report, receipt):
            with self.subTest(link=path.name):
                moved = path.rename(self.root / path.name)
                check(1)
                path.symlink_to(moved)
                check(1)
                path.unlink()
                moved.rename(path)

    def test_last_guard_requires_a_completed_asset_check(self):
        # Interrupt the real check-assets process during import in the disposable
        # checkout. The shell must not take an exit code alone as authorization.
        module = self.root / "scripts/qualification/gate/sources.py"
        original = module.read_text()
        for fault, expected, status in (
            ("raise SystemExit(0)", self.pin, 1),
            ("os._exit(0)", self.pin, 1),
            ("raise SystemExit(0)", "", 1),
            ("print('short'); raise SystemExit(0)", "short", 1),
            (f"print('{self.digest}'); raise SystemExit(0)", self.pin, 1),
            ("print('private output'); raise SystemExit(0)", self.pin, 1),
            ("print(os.environ['GATE_ASSETS']); raise SystemExit(0)", self.pin, 1),
            (f"print('{self.pin[:32]}\\x00{self.pin[32:]}'); raise SystemExit(0)", self.pin, 1),
            (f"print('{self.pin}\\n'); raise SystemExit(0)", self.pin, 1),
            (f"print('{self.pin}', end=''); raise SystemExit(0)", self.pin, 1),
            (f"print('{self.pin}'); raise SystemExit(7)", self.pin, 7),
            (f"Path(sys.argv[-1]).write_text('{self.pin}\\n'); raise SystemExit(7)", self.pin, 7),
        ):
            with self.subTest(fault=fault, expected=expected):
                module.write_text(original + "\n" + fault + "\n")
                result = self.run_guard(GATE_ASSETS=expected)
                self.assertEqual(result.returncode, status, result.stderr)
                self.assertNotIn("reached-helper", result.stdout)
                self.assertNotIn("private output", result.stdout + result.stderr)
                if status == 1:
                    self.assertIn("Missing or mismatched asset verification", result.stderr)

    def test_asset_receipt_requires_exact_bytes(self):
        # Exercise the writer and actual shell comparison in isolation. This
        # fixture deliberately lacks the sources needed for release approval.
        _, comparison = self.guard.split(' --out "$receipt" >/dev/null\n')
        receipt = self.root / "receipt"

        def check(status, expected=self.pin):
            result = subprocess.run(["bash", "-euc", comparison], cwd=self.root, timeout=5,
                                    env=dict(self.env, receipt=receipt, GATE_ASSETS=expected, GH_TOKEN="",
                                             GATE_NEEDS=json.dumps(self.jobs)),
                                    capture_output=True, text=True)
            self.assertEqual(result.returncode, status, result.stderr)
            if status:
                self.assertIn("Missing or mismatched asset verification", result.stderr)

        check(1)
        write_asset_receipt(receipt, asset_digest(self.root, self.records, self.digest))
        with self.assertRaises(FileExistsError):
            write_asset_receipt(receipt, self.digest)
        check(0)
        check(1, self.digest)
        raw = self.pin.encode("ascii")
        for data in (b"", raw, raw + b"\n\n", raw + b"\r\n", raw[:32] + b"\0" + raw[32:] + b"\n"):
            with self.subTest(data=data):
                receipt.write_bytes(data)
                check(1)
        for invalid in ("short", "A" * 64, "0" * 65):
            receipt.write_text(invalid + "\n")
            check(1, invalid)
        receipt.write_bytes(raw + b"\n")
        receipt.symlink_to(receipt.rename(self.root / "old-receipt"))
        check(1)

    def test_recheck_output_requires_the_completed_receipt_and_staged_files(self):
        output = self.base / "verified-output"
        env = dict(self.env, **action_source(self.batch.sha), GITHUB_SHA=self.batch.sha, GITHUB_ACTIONS="true",
                   GITHUB_JOB="publish", GITHUB_RUN_ID=self.batch.run_id, GITHUB_RUN_ATTEMPT=self.batch.run_attempt,
                   RUNNER_TEMP=str(self.base), GATE_NEEDS=json.dumps(self.jobs), GITHUB_OUTPUT=str(output))
        module = self.root / "scripts/qualification/gate/sources.py"
        original = module.read_text()
        line = f"assets={self.pin}\n".encode()

        def check(data, expected, *, status=0):
            output.write_bytes(b"")
            fault = "" if data is None else f"Path(os.environ['GITHUB_OUTPUT']).write_bytes({data!r})"
            module.write_text(original + f"\n{fault}\nraise SystemExit({status})\n")
            result = subprocess.run(["bash", "-c", self.recheck], cwd=self.root, env=env, timeout=15,
                                    capture_output=True)
            self.assertEqual(result.returncode, expected, result.stderr)
            self.assertEqual(output.read_bytes(), b"" if expected else line)
            self.assertEqual(list(self.base.glob("recheck.*")), [])

        # Isolate the shell handoff with the offline fixture's completed assets.
        check(line, 0)
        for data in (None, b"", b"assets=short\n", line + b"\n", line[:-1], line.replace(b"=", b"=\0"),
                     line.replace(b"assets", b"archive"), f"assets={self.digest}\n".encode()):
            with self.subTest(data=data):
                check(data, 1)
        with self.subTest(status=7):
            check(line, 7, status=7)
        sums = self.dist / "SHA256SUMS"
        sums.write_bytes(sums.read_bytes().splitlines(keepends=True)[0])
        check(line, 1)

    def return_fixture_receipt(self):
        module = self.root / "scripts/qualification/gate/sources.py"
        module.write_text(module.read_text() + f"\nPath(sys.argv[-1]).write_text('{self.pin}\\n')\nraise SystemExit(0)\n")

    def test_final_handoff_reopens_all_five_files_after_the_check(self):
        # Simulate the previous process returning a once-valid receipt. No
        # publishing helper or credential exists in the temporary repository.
        self.return_fixture_receipt()
        result = self.run_guard()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("reached-helper", result.stdout)
        message = "Missing or mismatched asset verification"
        for path in sorted(self.dist.iterdir()):
            with self.subTest(changed=path.name):
                original = path.read_bytes()
                path.write_bytes(original + b"\n")
                try:
                    self.refused(message)
                finally:
                    path.write_bytes(original)
        for arch in ARCHES:
            with self.subTest(copy=arch):
                path = self.dist / package(arch)
                source = self.inputs / f"package-{arch}" / path.name
                path.unlink()
                shutil.copyfile(source, path)
                try:
                    self.refused(message)
                finally:
                    path.unlink()
                    path.hardlink_to(source)
        self.refused(message, GATE_NEEDS=json.dumps(self.publisher("f" * 64)))
        moved = self.inputs.rename(self.root / "other")
        self.inputs.symlink_to(moved)
        self.refused(message)

    def test_last_digest_must_complete_with_exact_output(self):
        # Keep the receipt valid. An empty zero exit or a correct line followed
        # by a failed process must stop the shell, including under pipefail.
        self.return_fixture_receipt()
        checker = self.root / "scripts/qualification/gate/evidence.py"
        original = checker.read_text()
        for line, status in (("", 0), (self.pin + "\n\n", 0), (self.pin + "\n", 7)):
            with self.subTest(size=len(line), status=status):
                fault = f"    print({line!r}, end='')\n    raise SystemExit({status})\n"
                entry = 'if __name__ == "__main__":\n'
                checker.write_text(original.replace(entry, entry + fault))
                self.refused("Missing or mismatched asset verification")

    def test_downloaded_plans_require_real_checkout_directories(self):
        for name in (INVENTORY, HISTORY, INTEROP_ENTRY):
            parent = (self.root / name).parent
            moved = parent.rename(parent.with_suffix(".local"))
            parent.symlink_to(moved)
            with self.subTest(name=name):
                self.refused("untracked or unsafe plan input")
            parent.unlink()
            moved.rename(parent)

    def test_last_guard_recomputes_history_obligations_even_when_all_receipts_match(self):
        path = self.root / HISTORY
        history = json.loads(path.read_bytes())
        history["regressions"][0].append("second-step")
        path.write_text(canonical(history))
        self.refused("missing historical step in product shard")

    def test_matching_unit_substitutions_are_rejected_through_upload(self):
        scenarios = [f"scenario:{INTEROP_ENTRY}:{v['id']}" for v in INTEROP_VARIANTS]
        for shard in ("python:test.py", "node:test.mjs", *scenarios):
            changed = deepcopy(self.records)
            for arch in ARCHES:
                key = f"checks-{arch}-full"
                ledger = changed[key]["passed_by_shard"]
                ids = ledger[fingerprint(shard)]
                ids[-1] = fingerprint(shard + "#replacement")
                ids.sort()
                (self.inputs / key / "evidence.json").write_text(canonical(changed[key]))
            pins = producer_needs(self.inputs)
            jobs = self.publisher(fingerprint(canonical(changed))) | pins
            reason = "interop cases differ from checkout" if shard in scenarios else "unit cases differ from checkout"
            for publish, needs in ((False, pins), (True, jobs)):
                with self.subTest(shard=shard, publish=publish), self.assertRaisesRegex(GateError, reason):
                    validate_downloads(self.root, self.batch, needs, publish=publish)
            self.refused(reason, GATE_NEEDS=json.dumps(jobs))

    def test_builds_must_agree_on_unfiltered_cargo_targets_at_every_boundary(self):
        # Keep both local inventories internally consistent. Only comparing
        # the unfiltered build targets across architectures reveals the drift.
        for arch in ARCHES:
            for kind in ("rust", "sdk"):
                changed = deepcopy(self.records)
                build, full = f"package-{arch}", f"checks-{arch}-full"
                report = changed[full]
                report["empty_targets"][kind] = [fingerprint(f"{kind}:doc:other")]
                names = report["native_shards"][kind] + report["empty_targets"][kind]
                changed[build]["target_sha256"][kind] = fingerprint(canonical(sorted(names)))
                for key, name in ((build, "build.json"), (full, "evidence.json")):
                    (self.inputs / key / name).write_text(canonical(changed[key]))
                pins = producer_needs(self.inputs)
                jobs = self.publisher(fingerprint(canonical(changed))) | pins
                reason = "Cargo targets differ between architectures"
                for publish, needs in ((False, pins), (True, jobs)):
                    with self.subTest(arch=arch, kind=kind, publish=publish), self.assertRaisesRegex(GateError, reason):
                        validate_downloads(self.root, self.batch, needs, publish=publish)
                self.refused(reason, GATE_NEEDS=json.dumps(jobs))
                for key, name in ((build, "build.json"), (full, "evidence.json")):
                    shutil.copyfile(self.fixture / key / name, self.inputs / key / name)

    def test_native_manual_listing_is_bound_to_each_architecture_through_upload(self):
        inventory = deepcopy(self.inventory)
        source = "crates/paseo-daemon/tests/release_load_diag.rs#" + MANUAL_CASE
        inventory["ignored"][source] = "historical diagnostic"
        inventory["owners"][source] = [MANUAL_SHARD + "#" + MANUAL_CASE, MANUAL_OWNER]
        (self.root / INVENTORY).write_text(canonical(inventory))
        records = deepcopy(self.records)
        guard = fingerprint(MANUAL_SHARD + "#" + LOAD_GUARD)
        driver = fingerprint(MANUAL_SHARD)
        for arch in ARCHES:
            build = records[f"package-{arch}"]
            full = records[f"checks-{arch}-full"]
            full["inventory_sha256"] = inventory_digest(inventory)
            names = full["native_shards"]["rust"] + full["empty_targets"]["rust"] + [driver]
            build["target_sha256"]["rust"] = fingerprint(canonical(sorted(names)))
            listed = [LOAD_GUARD, MANUAL_CASE] if arch == "aarch64" else []
            if listed:
                full["native_shards"]["rust"] = sorted([*full["native_shards"]["rust"], driver])
                full["passed_by_shard"][driver] = [guard]
                full["total"] += 1
                full["passed"] += 1
            note = dict(manual=[MANUAL_CASE], listed=listed, ignored=[MANUAL_CASE] if listed else [],
                        list_exit=0, ignore_list_exit=0)
            full["manual_listing_sha256"] = fingerprint(canonical(note))

        def refresh(changed):
            for arch in ARCHES:
                for key, name in ((f"package-{arch}", "build.json"), (f"checks-{arch}-full", "evidence.json")):
                    (self.inputs / key / name).write_text(canonical(changed[key]))
            pins = producer_needs(self.inputs)
            return pins, self.publisher(fingerprint(canonical(changed))) | pins

        pins, jobs = refresh(records)
        approved = validate_downloads(self.root, self.batch, pins, publish=False)
        self.assertEqual(validate_downloads(self.root, self.batch, jobs, publish=True), approved)
        for arch, other in (("aarch64", "x86_64"), ("x86_64", "aarch64")):
            for mutation in ("missing", "foreign", "empty", "wrong platform", "misplaced", "manual", "stale"):
                changed = deepcopy(records)
                report = changed[f"checks-{arch}-full"]
                ledger = report["passed_by_shard"]
                targets = report["native_shards"]["rust"]
                if mutation == "missing":
                    del report["manual_listing_sha256"]
                elif mutation == "foreign":
                    report["manual_listing_sha256"] = records[f"checks-{other}-full"]["manual_listing_sha256"]
                elif mutation == "empty":
                    report["empty_targets"]["rust"].append(driver)
                    report["empty_targets"]["rust"].sort()
                elif mutation == "stale":
                    old = dict(manual=[MANUAL_CASE], listed=[MANUAL_CASE], ignored=[MANUAL_CASE],
                               list_exit=0, ignore_list_exit=0)
                    report["manual_listing_sha256"] = fingerprint(canonical(old))
                elif mutation == "wrong platform":
                    if arch == "aarch64":
                        del ledger[driver]
                        targets.remove(driver)
                    else:
                        ledger[driver] = [guard]
                        targets.append(driver)
                        targets.sort()
                elif mutation == "manual":
                    ledger[driver] = [fingerprint(MANUAL_SHARD + "#" + MANUAL_CASE)]
                else:
                    if arch == "aarch64":
                        ledger[driver] = [fingerprint(MANUAL_SHARD + "#other")]
                    shard = fingerprint("rust:lib:lib:lib")
                    ledger[shard] = sorted([*ledger[shard], guard])
                report["total"] = report["passed"] = sum(map(len, ledger.values()))
                pins, jobs = refresh(changed)
                for publish, needs in ((False, pins), (True, jobs)):
                    with self.subTest(arch=arch, mutation=mutation, publish=publish), self.assertRaisesRegex(
                            GateError, "historical load"):
                        validate_downloads(self.root, self.batch, needs, publish=publish)
                self.refused("historical load", GATE_NEEDS=json.dumps(jobs))

    def test_final_guard_requires_current_sources_and_approval(self):
        inventory = {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in self.dist.iterdir()}
        self.assertEqual(set(inventory), {package(a) for a in ARCHES} |
                         {"release-manifest.json", "BUILD_REPORT.json", "SHA256SUMS"})
        expected = {"admission": self.digest, "assets": inventory}
        self.assertEqual(self.pin, hashlib.sha256(canonical(expected).encode()).hexdigest())
        self.assertEqual(self.pin, asset_digest(self.root, self.records, self.digest))
        self.assertNotEqual(self.pin, asset_digest(self.root, self.records, "a" * 64))
        for state in ("", "paused", "Enabled", "enabled "):
            self.refused("not explicitly enabled", PUBLISH_STATE=state)
        for pin in ("", "0" * 64, self.digest):
            self.refused("differ from the publish recheck", GATE_ASSETS=pin)
        self.refused("wrong build receipt", GITHUB_RUN_ATTEMPT="3")
        self.refused("missing or unverifiable release tag", **action_source(self.batch.sha, "push", "v1.0.0", "tag"))
        self.refused("unexpected release job", GITHUB_JOB="admit")
        for job in self.jobs:
            needs = deepcopy(self.jobs)
            needs[job]["result"] = "skipped"
            self.refused(f"{job} did not succeed", GATE_NEEDS=json.dumps(needs))
        # Even a matching fingerprint cannot substitute for missing sources.
        self.refused("scripts/qualification/full/run.py")
        (self.root / "scripts/release/deploy.py").write_bytes(b"# changed\n")
        self.refused("checkout is not clean")

    def test_checksum_tool_alone_misses_changed_metadata_and_partial_list(self):
        def checksum_passes():
            subprocess.run(["bash", "-ec", self.sums], cwd=self.dist, env=self.env,
                           capture_output=True, check=True, timeout=15)

        for name in ("release-manifest.json", "BUILD_REPORT.json"):
            path = self.dist / name
            original = path.read_bytes()
            for data in (b"{}", original + b"\n"):
                path.write_bytes(data)
                checksum_passes()
                self.refused("differ from the publish recheck")
            path.write_bytes(original)
        sums = self.dist / "SHA256SUMS"
        lines = sums.read_bytes().splitlines(True)
        self.assertEqual(len(lines), 2)
        for index, arch in enumerate(sorted(ARCHES)):
            sums.write_bytes(lines[1 - index])
            checksum_passes()
            self.refused("incomplete or changed SHA256SUMS")
            path = self.dist / package(arch)
            path.unlink()
            path.write_bytes(b"replacement")
            checksum_passes()
            self.refused("not the original download")
            changed = hashlib.sha256(path.read_bytes()).hexdigest()
            replacement = f"{changed}  {path.name}\n".encode()
            sums.write_bytes(replacement + lines[1 - index])
            checksum_passes()
            self.refused("not the original download")
            path.unlink()
            path.hardlink_to(self.inputs / f"package-{arch}" / path.name)

    def test_final_inventory_rejects_missing_linked_and_extra_files(self):
        for path in sorted(self.dist.iterdir()):
            with self.subTest(file=path.name):
                saved = path.rename(self.root / path.name)
                self.refused("unexpected artifacts in dist")
                path.symlink_to(saved)
                self.refused({"SHA256SUMS": "changed SHA256SUMS", "release-manifest.json": "unsafe",
                              "BUILD_REPORT.json": "unsafe"}.get(path.name, "not the original download"))
                path.unlink()
                saved.rename(path)
        (self.dist / "unrelated.tar.gz").touch()
        self.refused("unexpected artifacts in dist")

    def test_yaml_requires_asset_guard_before_publisher(self):
        for index in (-2, -1):
            for before in ("-I -S ", "--asset-digest", "pipefail"):
                doc = deepcopy(self.doc)
                step = doc["jobs"]["publish"]["steps"][index]
                step["run"] = step["run"].replace(before, "")
                with self.subTest(index=index, removed=before), self.assertRaisesRegex(GateError, "invalid step"):
                    verify_layout(doc)
        for before in ('GITHUB_OUTPUT="$receipt" ', 'cmp -s "$receipt" - <<< "$line"', self.sums):
            doc = deepcopy(self.doc)
            step = doc["jobs"]["publish"]["steps"][-2]
            step["run"] = step["run"].replace(before, "")
            with self.subTest(removed=before), self.assertRaisesRegex(GateError, "invalid step"):
                verify_layout(doc)
        for field in ("GATE_ASSETS", "GATE_NEEDS", "PUBLISH_STATE"):
            doc = deepcopy(self.doc)
            doc["jobs"]["publish"]["steps"][-1]["env"].pop(field)
            with self.subTest(field=field), self.assertRaisesRegex(GateError, "invalid step"):
                verify_layout(doc)
        for before, after in (("check-assets", "verify-layout"), ("env -u GH_TOKEN ", ""),
                              ('<<< "$GATE_ASSETS"', '< "$receipt"'), (' --out "$receipt"', ""),
                              (' || -L "$receipt"', ""), ("{64}", "+"), ("exit 1", "exit 0"),
                              ("set -euo pipefail", "set -uo pipefail"), ("check-assets", "check-assets || true")):
            doc = deepcopy(self.doc)
            step = doc["jobs"]["publish"]["steps"][-1]
            step["run"] = step["run"].replace(before, after)
            with self.subTest(change=after), self.assertRaisesRegex(GateError, "invalid step"):
                verify_layout(doc)
