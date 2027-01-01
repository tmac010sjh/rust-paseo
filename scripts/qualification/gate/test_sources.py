"""Offline negatives for the public inputs used by full and publish."""
from __future__ import annotations

from copy import deepcopy
import hashlib
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from evidence import ROOT, GateError
from full_plan import inventory_digest, unit_cases
from sources import (CATALOG, COMMON, FULL, FULL_NODE, FULL_RUNTIME, FULL_TOOLS, HISTORY, HISTORY_ARCHIVE,
                     HISTORY_LOADER, INVENTORY, OPENCODE_INTEGRITY, OPENCODE_PACKAGES,
                     PLAN_EXPORT, PROFILE_ASSETS, PROFILES, PUBLIC_HISTORY,
                     PUBLISH, REPORT_AUDIT, REVERSE_DRIVERS, SHARED_DRIVERS, SUITE_INPUTS, source_graph, verify_npm)
from test_gate import INTEROP_ENTRY, INTEROP_FILES, INTEROP_PINS, INTEROP_VARIANTS

PACKAGES = ("cli", "client", "protocol", "relay", "server")


def npm_inputs(version):
    cli = "@getpaseo/cli"
    manifest = {"dependencies": {cli: version}}
    entry = {"version": version, "resolved": "https://registry.npmjs.org/example.tgz",
             "integrity": "sha512-" + "A" * 86 + "=="}
    packages = {f"node_modules/@getpaseo/{name}": entry.copy() for name in PACKAGES}
    return manifest, {"packages": {"": manifest, **packages}}


class PublicInputsTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)

    def put(self, name, value):
        path = self.root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(value))
        return hashlib.sha256(path.read_bytes()).hexdigest()

    def test_stale_or_private_npm_inputs(self):
        for _, version in PROFILES.values():
            manifest, lock = npm_inputs(version)
            verify_npm(manifest, lock, version)
            other = "0.18.2" if version == "0.21.0" else "0.21.0"
            with self.assertRaisesRegex(GateError, "must pin"):
                verify_npm(manifest, lock, other)
            for change in ({"integrity": ""}, {"resolved": "file:../local"}, {"resolved": "https://mirror.invalid/x"}):
                with self.subTest(version=version, change=change), self.assertRaisesRegex(GateError, "registry"):
                    lock["packages"]["node_modules/child"] = dict(lock["packages"]["node_modules/@getpaseo/cli"]) | change
                    verify_npm(manifest, lock, version)

    def test_upstream_runtime_must_match_the_selected_version(self):
        # oracle.mjs loads this legacy corpus independently of the npm locks.
        corpus = "tests/fixtures/node_compat/v0.18.2.json"
        for version in (None, "0.21.0", "0.18.2"):
            self.put(corpus, {"baselineVersion": version})
            with self.subTest(corpus_version=version):
                if version == "0.18.2":
                    self.assertEqual(source_graph(self.root, {corpus}, {corpus}), {corpus})
                else:
                    with self.assertRaisesRegex(GateError, "compatibility corpus"):
                        source_graph(self.root, {corpus}, {corpus})

        base = "node_modules/@getpaseo"
        nested = base + "/cli/node_modules/@getpaseo"
        for _, version in PROFILES.values():
            manifest, lock = npm_inputs(version)
            packages = lock["packages"]
            for name in PACKAGES:
                key = f"{base}/{name}"
                for change in (None, "0.0.0"):
                    with self.subTest(version=version, package=name, change=change):
                        original = packages.pop(key)
                        if change:
                            packages[key] = dict(original, version=change)
                        with self.assertRaisesRegex(GateError, "must pin"):
                            verify_npm(manifest, lock, version)
                        packages[key] = original
            for name in PACKAGES[1:]:
                packages[f"{nested}/{name}"] = packages[f"{base}/{name}"].copy()
            if version == "0.18.2":
                verify_npm(manifest, lock, version)
                packages[f"{nested}/client"]["version"] = "0.21.0"
                with self.assertRaisesRegex(GateError, "must pin"):
                    verify_npm(manifest, lock, version)
            else:
                with self.assertRaisesRegex(GateError, "unexpected nested"):
                    verify_npm(manifest, lock, version)

    def history(self):
        archived = {"bug-20261216-047d08.md": hashlib.sha256(b"archived").hexdigest()}
        digest = self.put(HISTORY_ARCHIVE, archived)
        # A small, isolated review index for the standalone wiring fixtures.
        # The public checkout audit always uses the pinned production index.
        self.enterContext(patch("sources.HISTORY_ARCHIVE_SHA256", digest))
        loader = self.root / HISTORY_LOADER
        loader.parent.mkdir(parents=True, exist_ok=True)
        loader.write_text(f"ARCHIVE_DIGEST = {digest!r}\n")
        pins = {Path(PUBLIC_HISTORY).name: self.put(PUBLIC_HISTORY, "reviewed"), **archived}
        self.put(HISTORY, {"sources_sha256": pins})
        return pins, {HISTORY, HISTORY_ARCHIVE, HISTORY_LOADER, PUBLIC_HISTORY}

    def test_historical_sources_match_tracked_files_and_bytes(self):
        pins, files = self.history()
        name = PUBLIC_HISTORY
        for changed, tracked, reason in (
            ({}, files, "missing historical"),
            (pins, files - {name}, "untracked=1"),
            (pins, files | {"docs/prd/bug-new.md"}, "missing=1"),
            ({"../bug-other.md": "0" * 64}, files, "sources differ"),
        ):
            self.put(HISTORY, {"sources_sha256": changed})
            with self.subTest(reason=reason), self.assertRaisesRegex(GateError, reason):
                source_graph(self.root, tracked, {HISTORY})
        self.put(HISTORY, {"sources_sha256": pins})
        self.assertEqual(source_graph(self.root, files | {"docs/prd/bug-sub/other.md"}, {HISTORY}), files)
        self.put(name, "changed")
        with self.assertRaisesRegex(GateError, "regression digest mismatch"):
            source_graph(self.root, files, {HISTORY})
        path = self.root / name
        path.unlink()
        path.symlink_to(self.root / HISTORY)
        with self.assertRaisesRegex(GateError, "linked source"):
            source_graph(self.root, files, {HISTORY})

    def test_archived_history_is_pinned_and_present_originals_are_always_checked(self):
        pins, files = self.history()
        self.assertEqual(source_graph(self.root, files, {HISTORY}), files)
        for required in (HISTORY_LOADER, HISTORY_ARCHIVE):
            with self.subTest(required=required), self.assertRaisesRegex(GateError, "untracked"):
                source_graph(self.root, files - {required}, {HISTORY})
        archived = "bug-20261216-047d08.md"
        name = "docs/prd/" + archived
        path = self.root / name
        path.write_bytes(b"archived")
        self.assertEqual(source_graph(self.root, files | {name}, {HISTORY}), files | {name})
        with self.assertRaisesRegex(GateError, "untracked=1"):
            source_graph(self.root, files, {HISTORY})
        path.write_bytes(b"changed")
        with self.assertRaisesRegex(GateError, "regression digest mismatch"):
            source_graph(self.root, files | {name}, {HISTORY})
        path.unlink()
        path.symlink_to(self.root / PUBLIC_HISTORY)
        with self.assertRaisesRegex(GateError, "linked source"):
            source_graph(self.root, files | {name}, {HISTORY})
        path.unlink()
        for change, reason in (({archived: "f" * 64}, "archived historical regression digest"),
                               ({"bug-new.md": "a" * 64}, "missing=1")):
            self.put(HISTORY, {"sources_sha256": pins | change})
            with self.subTest(change=change), self.assertRaisesRegex(GateError, reason):
                source_graph(self.root, files, {HISTORY})
        self.put(HISTORY, {"sources_sha256": {Path(PUBLIC_HISTORY).name: pins[Path(PUBLIC_HISTORY).name]}})
        with self.assertRaisesRegex(GateError, "unregistered=1"):
            source_graph(self.root, files, {HISTORY})
        (self.root / PUBLIC_HISTORY).unlink()
        self.put(HISTORY, {"sources_sha256": {archived: pins[archived]}})
        with self.assertRaisesRegex(GateError, "missing public historical"):
            source_graph(self.root, files - {PUBLIC_HISTORY}, {HISTORY})

    def test_history_loader_and_catalog_cannot_replace_the_reviewed_archive(self):
        pins, files = self.history()
        product = f"{FULL}/product.py"
        (self.root / FULL).mkdir(parents=True)
        (self.root / product).write_text("from history_sources import archived_sources\n")
        self.assertEqual(source_graph(self.root, files | {product}, {product}), {product, HISTORY_LOADER})
        with self.assertRaisesRegex(GateError, "import not present"):
            source_graph(self.root, (files | {product}) - {HISTORY_LOADER}, {product})
        loader = self.root / HISTORY_LOADER
        loader.write_text("ARCHIVE_DIGEST = 'wrong'\n")
        with self.assertRaisesRegex(GateError, "does not match"):
            source_graph(self.root, files, {HISTORY})
        changed = {"bug-20261216-047d08.md": "a" * 64}
        digest = self.put(HISTORY_ARCHIVE, changed)
        loader.write_text(f"ARCHIVE_DIGEST = {digest!r}\n")
        self.put(HISTORY, {"sources_sha256": pins | changed})
        with self.assertRaisesRegex(GateError, "unreviewed historical"):
            source_graph(self.root, files, {HISTORY})

    def test_history_directory_requires_exact_direct_children_and_real_parents(self):
        _, files = self.history()
        original = self.root / PUBLIC_HISTORY
        self.put("docs/prd/sub/bug-nested.md", "nested")
        self.put("docs/prd/bug-local.md.bak", "backup")
        self.assertEqual(source_graph(self.root, files, {HISTORY}), files)
        other = original.with_name("bug-other.md")
        original.rename(other)
        with self.assertRaisesRegex(GateError, "directory differs: missing=1, untracked=1"):
            source_graph(self.root, files, {HISTORY})
        other.unlink()
        with self.assertRaisesRegex(GateError, "directory differs: missing=1, untracked=0"):
            source_graph(self.root, files, {HISTORY})
        self.put(PUBLIC_HISTORY, "reviewed")
        for parent in (original.parent, original.parent.parent):
            moved = parent.rename(parent.with_suffix(".moved"))
            with self.assertRaisesRegex(GateError, "cannot enumerate historical regression"):
                source_graph(self.root, files, {HISTORY})
            parent.symlink_to(moved)
            with self.assertRaisesRegex(GateError, "linked historical regression"):
                source_graph(self.root, files, {HISTORY})
            parent.unlink()
            moved.rename(parent)

    def catalog(self, snapshot):
        profile, version = PROFILES[snapshot]
        _, files = self.history()
        files.add(snapshot)
        pins = {os.path.relpath(path, CATALOG): hashlib.sha256((self.root / path).read_bytes()).hexdigest()
                for path in (HISTORY, HISTORY_ARCHIVE, HISTORY_LOADER)}
        for name, data in zip(("package.json", "package-lock.json"), npm_inputs(version)):
            relative = f"{profile}/{name}"
            files.add(f"{CATALOG}/{relative}")
            pins[relative] = self.put(f"{CATALOG}/{relative}", data)
        for path in (SHARED_DRIVERS - {HISTORY_LOADER}) | (REVERSE_DRIVERS if profile == "oracle" else set()):
            files.add(path)
            relative = Path(path).relative_to("scripts/product_cases")
            pins[f"../{relative}"] = self.put(path, "driver")
        for path in PROFILE_ASSETS[profile] - {HISTORY_ARCHIVE}:
            files.add(path)
            pins[os.path.relpath(path, CATALOG)] = self.put(path, "fixture")
        module, symbol = (("catalog", "SNAPSHOT_SHA256") if profile == "oracle" else ("legacy", "LEGACY_SHA256"))
        loader = f"{COMMON}/{module}.py"
        files.add(loader)

        def register(new_pins, *, refresh=True, **extra):
            packages = {name: hashlib.sha256(name.encode()).hexdigest() for name in PACKAGES}
            digest = self.put(snapshot, {"schema_version": 2, "packages": packages, "files": new_pins,
                                         "plan_sha256": "a" * 64, **extra})
            if refresh:
                (self.root / loader).write_text(f"{symbol} = '{digest}'\n")

        register(pins)
        return pins, files, register

    def test_profile_assets_cannot_be_dropped_while_refreshing_loader(self):
        for snapshot, (profile, _) in PROFILES.items():
            pins, files, register = self.catalog(snapshot)
            required = PROFILE_ASSETS[profile]
            self.assertEqual(len(required), 25 if profile == "oracle" else 24)
            self.assertIn(HISTORY_ARCHIVE, required)
            self.assertIn(f"{CATALOG}/folder-cases.json", required)
            self.assertEqual(f"{CATALOG}/export-cli.mjs" in required, profile == "legacy")
            self.assertIn("scripts/sdk_folder/tree.mjs", required)
            self.assertIn("scripts/sdk_file/observe.mjs", required)
            self.assertEqual(source_graph(self.root, files, {snapshot}), files)
            for path in sorted(required):
                relative = os.path.relpath(path, CATALOG)
                register({k: v for k, v in pins.items() if k != relative})
                with self.subTest(profile=profile, path=path), self.assertRaisesRegex(GateError, "missing product asset"):
                    source_graph(self.root, files, {snapshot})
            register(pins)

    def test_shared_drivers_cannot_disappear_or_be_replaced(self):
        for snapshot, (profile, _) in PROFILES.items():
            pins, files, register = self.catalog(snapshot)
            names = ["restart_inspect.py", "schedule.py", "schedule.mjs", "sdk.py", "sdk.mjs", "dispatch.py",
                     "api.py", "browser-host.mjs", "browser_host.py", "candidate.py", "config.py",
                     "obligations.py", "oracle.py", "wire.py", "history_sources.py"]
            if profile == "oracle":
                names.extend(["reverse.py", "extension_actions.py", "extension_daemon.py", "extension_restart.py"])
            else:
                self.assertNotIn("../common/extension_restart.py", pins)
            for name in names:
                key = f"../common/{name}"
                driver = f"{COMMON}/{name}"
                original = (self.root / driver).read_bytes()
                with self.subTest(snapshot=snapshot, name=name):
                    register({k: v for k, v in pins.items() if k != key})
                    with self.assertRaisesRegex(GateError, "missing (shared|reverse) driver pins"):
                        source_graph(self.root, files, {snapshot})
                    register(pins)
                    with self.assertRaisesRegex(GateError, "untracked"):
                        source_graph(self.root, files - {driver}, {snapshot})
                    (self.root / driver).unlink()
                    with self.assertRaisesRegex(GateError, "missing"):
                        source_graph(self.root, files, {snapshot})
                    changed = self.put(driver, "changed")
                    with self.assertRaisesRegex(GateError, "catalog digest mismatch"):
                        source_graph(self.root, files, {snapshot})
                    register(pins | {key: changed}, refresh=False)
                    with self.assertRaisesRegex(GateError, "does not match"):
                        source_graph(self.root, files, {snapshot})
                    (self.root / driver).write_bytes(original)
                    register(pins)
                    self.assertEqual(source_graph(self.root, files, {snapshot}), files)

    def test_python_leaf_distinguishes_path_comparisons_from_file_reads(self):
        leaf = f"{FULL}/python_leaf.py"
        path = self.root / leaf
        path.parent.mkdir(parents=True)
        host = "scripts/tests/test_workspace_artifacts.py"
        active = "scripts/tests/test_acceptance_r110.py"
        self.put(active, "test")
        code = ("def main():\n"
                "    artifacts = scripts / 'tests/test_workspace_artifacts.py'\n"
                "    r110 = scripts / 'tests/test_acceptance_r110.py'\n"
                "    if path in (r110, artifacts) and path == artifacts: return\n")
        path.write_text(code)
        files = {leaf, active}
        self.assertEqual(source_graph(self.root, files, {leaf}), files)
        with self.assertRaisesRegex(GateError, active):
            source_graph(self.root, {leaf}, {leaf})
        for suffix in ("    artifacts.read_bytes()\n", "    run('tests/test_workspace_artifacts.py')\n"):
            path.write_text(code + suffix)
            with self.subTest(suffix=suffix), self.assertRaisesRegex(GateError, host):
                source_graph(self.root, files, {leaf})
        path.write_text(code)
        with self.assertRaisesRegex(GateError, host):
            source_graph(self.root, files | {host}, {leaf})

    def test_restart_history_cannot_be_replaced_with_a_matching_pair(self):
        listing = f"{FULL}/restart-inputs.ls-tree"
        record = "scripts/restart_perf/evidence/round4.json"
        files = {listing, record}
        self.assertTrue(files <= SUITE_INPUTS["full"])
        for suite in ("smoke", "load"):
            self.assertTrue(files.isdisjoint(SUITE_INPUTS[suite]))
        path = self.root / listing
        path.parent.mkdir(parents=True)
        path.write_text("100644 blob " + "a" * 40 + "\tCargo.toml\n")
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        self.put(record, {"products": {"inputs": {"A": digest, "B": digest}}})
        for name in files:
            with self.subTest(name=name):
                with self.assertRaisesRegex(GateError, "untracked"):
                    source_graph(self.root, files - {name}, {name})
                with self.assertRaisesRegex(GateError, "restart regression input differs"):
                    source_graph(self.root, files, {name})

    def test_full_node_version_is_exact_and_tracked(self):
        self.assertIn(FULL_NODE, SUITE_INPUTS["full"])
        path = self.root / FULL_NODE
        path.parent.mkdir(parents=True)
        for value in ("", "26", "26.x", "v26.13.1", "26.13.1\n22.16.0", "26.013.1", "latest"):
            path.write_text(value)
            with self.subTest(value=value), self.assertRaises(GateError):
                source_graph(self.root, {FULL_NODE}, {FULL_NODE})
        path.write_text("26.13.1\n")
        self.assertEqual(source_graph(self.root, {FULL_NODE}, {FULL_NODE}), {FULL_NODE})
        with self.assertRaises(GateError):
            source_graph(self.root, set(), {FULL_NODE})
        path.rename(path.with_name("other"))
        path.symlink_to("other")
        with self.assertRaises(GateError):
            source_graph(self.root, {FULL_NODE}, {FULL_NODE})

    def reviewed_scripts(self):
        groups = {k: {k + ".py": "fixture"} for k in ("aggregate", "manual")}
        groups["python"] = {"python.py": [1, inventory_digest(["test_unit"])]}
        groups["node"] = {"node.mjs": [1, inventory_digest(["unit"])]}
        declaration = f"{FULL}/host_operator.py"
        groups["helpers"] = ["helper", "_rust-paseo", declaration]
        drivers = ["scripts/async_lifetime/verify.py", "scripts/peer_turns/verify.py",
                   "scripts/upgrade_recovery/verify.py"]
        matrix = [*drivers, "scripts/io_recovery/verify.py"]
        lines = ["lines.py", "crates/paseo-daemon/tests/queue_reconnect.mjs"]
        probe, delivery = (f"scripts/product_cases/host_operator/{name}.mjs" for name in ("probe", "delivery"))
        sources = {
            "matrix_sources": [*drivers, "scripts/upgrade_recovery/fixtures.py", "scripts/upgrade_recovery/interrupt.py",
                               "scripts/io_recovery/archive.py", "scripts/io_recovery/matrix.py",
                               "scripts/io_recovery/oracle.py", "scripts/io_recovery/probe.py"],
            "line_sources": [*lines, "scripts/tui_retention/replay.py", "tests/web-project-folders.mjs",
                             "crates/paseo-daemon/tests/fixtures/provider_peer.py"],
            "host_operator_sources": [probe, delivery, "scripts/product_cases/host_operator/verify.py"],
        }
        groups["scenarios"] = {
            probe: [{"id": "default", "proof": "host-operator", "args": ["{debug}"]},
                    {"id": "receipts-only", "proof": "host-operator", "args": ["{debug}", "--receipts-only"]}],
            delivery: [{"id": "delivery", "proof": "host-operator", "args": []}],
        }
        for names, proof in ((matrix, "matrix"), (lines, "named-lines")):
            for name in names:
                groups["scenarios"][name] = [{"id": "default", "proof": proof, "args": []}]
        groups["helpers"].extend(name for names in sources.values() for name in names if name not in groups["scenarios"])
        files = {INVENTORY}
        for names in groups.values():
            for name in names:
                path = self.root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(f"#!/usr/bin/env python3\n# {name}\nraise AssertionError('must not import')\n")
                files.add(name)
        (self.root / declaration).write_text("OPERATIONS = {'default': {'active': 12}, 'receipts-only': {'receipt': 9}}\n"
                                             "raise AssertionError('must not import')\n")
        (self.root / "python.py").write_text("def test_unit(): pass\n")
        (self.root / "node.mjs").write_text("test('unit', () => {});\n")
        groups["scenarios"][INTEROP_ENTRY] = deepcopy(INTEROP_VARIANTS)
        for name, text in INTEROP_FILES.items():
            path = self.root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text)
            if name != INTEROP_ENTRY and name.endswith(".mjs"):
                groups["helpers"].append(name)
            files.add(name)
        pins = {key: {name: hashlib.sha256((self.root / name).read_bytes()).hexdigest() for name in names}
                for key, names in sources.items()}
        files.update(("lib.rs", "helper.rs"))
        (self.root / "lib.rs").write_text('#[test]\n#[ignore = "native fixture"]\nfn test() {}\n'
                                          '#[tokio::test(flavor = "current_thread")]\n// fixture\nasync fn basic() {}\n')
        (self.root / "helper.rs").write_text("fn helper() {}\n")
        inventory = dict(groups=groups, manual_python={}, matrix_sha256=inventory_digest(groups["scenarios"]), **pins,
                         interop_checks=deepcopy(INTEROP_PINS),
                         matrix_cases={name: [1, inventory_digest(["test"])] for name in matrix},
                         rust_declarations=inventory_digest([("helper.rs", []), ("lib.rs", ["basic", "test"])]),
                         ignored={"lib.rs#test": "native fixture"}, owners={"lib.rs#test": ["rust:lib#test", "run"]})
        self.put(INVENTORY, inventory)
        return files, inventory

    def test_rust_inventory_covers_all_paths_and_declarations(self):
        files, inventory = self.reviewed_scripts()
        self.assertEqual(source_graph(self.root, files, {INVENTORY}), {INVENTORY})
        for digest in (None, "0" * 64, inventory_digest([("lib.rs", ["basic", "test"])])):
            self.put(INVENTORY, inventory | {"rust_declarations": digest})
            with self.assertRaisesRegex(GateError, "Rust test declarations"):
                source_graph(self.root, files, {INVENTORY})
        self.put(INVENTORY, inventory)
        helper = self.root / "helper.rs"
        with self.assertRaisesRegex(GateError, "Rust test declarations"):
            source_graph(self.root, files - {"helper.rs"}, {INVENTORY})
        helper.write_text("#[test] fn added() {}\n")
        with self.assertRaisesRegex(GateError, "script inventory differs.*Rust test declarations"):
            source_graph(self.root, files - {"helper"}, {INVENTORY})
        helper.rename(self.root / "extra.rs")
        helper.symlink_to("extra.rs")
        with self.assertRaisesRegex(GateError, "unsafe Rust source"):
            source_graph(self.root, files, {INVENTORY})
        helper.unlink()
        helper.write_text("fn helper() {}\n")
        library = self.root / "lib.rs"
        original = library.read_text()
        for changed in (original.replace("basic", "renamed"), original.replace("#[test]", ""),
                        original + "mod other { #[test] fn basic() {} }\n"):
            library.write_text(changed)
            with self.assertRaisesRegex(GateError, "Rust test declarations"):
                source_graph(self.root, files, {INVENTORY})

    def test_rust_ignores_require_matching_reasons_and_owners(self):
        files, inventory = self.reviewed_scripts()
        for key, value in (("ignored", {}), ("ignored", {"lib.rs#test": "other"}), ("owners", {})):
            self.put(INVENTORY, inventory | {key: value})
            with self.assertRaisesRegex(GateError, "ignore"):
                source_graph(self.root, files, {INVENTORY})
        self.put(INVENTORY, inventory)
        library = self.root / "lib.rs"
        original = library.read_text()
        for replacement in ("", "#[ignore]", '#[ignore = "other"]', '#[ignore = ""]', "#[cfg_attr(unix, ignore)]"):
            library.write_text(original.replace('#[ignore = "native fixture"]', replacement))
            with self.subTest(replacement=replacement), self.assertRaisesRegex(GateError, "ignore"):
                source_graph(self.root, files, {INVENTORY})
        library.write_text(original + "mod other {\n" + original + "}\n")
        with self.assertRaisesRegex(GateError, "duplicate Rust ignore"):
            source_graph(self.root, files, {INVENTORY})

    def test_scenario_sources_match_reviewed_matrix_and_all_three_source_groups(self):
        files, inventory = self.reviewed_scripts()
        self.assertEqual(source_graph(self.root, files, {INVENTORY}), {INVENTORY})
        changed = deepcopy(inventory)
        changed["groups"]["scenarios"]["lines.py"][0]["args"].append("--partial")
        self.put(INVENTORY, changed)
        with self.assertRaisesRegex(GateError, "scenario matrix differs"):
            source_graph(self.root, files, {INVENTORY})
        for variants in ([], [{"id": True, "proof": "named-lines"}],
                         [{"id": "default", "proof": "named-lines", "case_ids": ["substitute"]}],
                         inventory["groups"]["scenarios"]["lines.py"] * 2):
            changed["groups"]["scenarios"]["lines.py"] = variants
            changed["matrix_sha256"] = inventory_digest(changed["groups"]["scenarios"])
            self.put(INVENTORY, changed)
            with self.subTest(variants=variants), self.assertRaisesRegex(GateError, "scenario"):
                source_graph(self.root, files, {INVENTORY})
        for key in ("matrix_sources", "line_sources", "host_operator_sources"):
            pins = inventory[key]
            name = next(iter(pins))
            for replacement in (None, {}, {k: v for k, v in pins.items() if k != name},
                                pins | {"manual.py": pins[name]}, pins | {name: "0" * 64}):
                with self.subTest(group=key, size=len(replacement or {})), self.assertRaisesRegex(GateError, key):
                    self.put(INVENTORY, inventory | {key: replacement})
                    source_graph(self.root, files, {INVENTORY})
            self.put(INVENTORY, inventory)
            path = self.root / name
            original = path.read_bytes()
            path.write_bytes(original + b"# changed\n")
            with self.assertRaisesRegex(GateError, "changed " + key):
                source_graph(self.root, files, {INVENTORY})
            path.write_bytes(original)

    def test_host_operator_modes_must_match_the_checked_out_declaration(self):
        files, inventory = self.reviewed_scripts()
        self.assertEqual(source_graph(self.root, files, {INVENTORY}), {INVENTORY})
        for action in ("omit", "order", "flag", "delivery", "extra"):
            changed = deepcopy(inventory)
            scenarios = changed["groups"]["scenarios"]
            probe = scenarios["scripts/product_cases/host_operator/probe.mjs"]
            if action == "omit":
                probe.pop()
            elif action == "order":
                probe.reverse()
            elif action == "flag":
                probe[-1]["args"][-1] = "--release-only"
            elif action == "delivery":
                scenarios["scripts/product_cases/host_operator/delivery.mjs"][0]["proof"] = "ok=true"
            else:
                changed["groups"]["helpers"].remove("helper")
                scenarios["helper"] = [{"id": "extra", "proof": "host-operator", "args": []}]
            changed["matrix_sha256"] = inventory_digest(scenarios)
            self.put(INVENTORY, changed)
            with self.subTest(action=action), self.assertRaisesRegex(GateError, "host operator"):
                source_graph(self.root, files, {INVENTORY})

        self.put(INVENTORY, inventory)
        for source in ("pass", "OPERATIONS = modes()", "OPERATIONS = {'default': {}, 'default': {}, 'receipts-only': {}}",
                       "OPERATIONS = {'default': {}, 'receipts-only': {}, 'restart-only': {}}"):
            (self.root / FULL / "host_operator.py").write_text(source)
            with self.subTest(source=source), self.assertRaisesRegex(GateError, "host operator"):
                source_graph(self.root, files, {INVENTORY})

    def test_interop_modes_and_ids_must_match_the_checked_out_sources(self):
        files, inventory = self.reviewed_scripts()
        self.assertEqual(source_graph(self.root, files, {INVENTORY}), {INVENTORY})
        for mode in INTEROP_PINS:
            for action in ("remove", "change", "wrong_count"):
                changed = deepcopy(inventory)
                pins = changed["interop_checks"]
                if action == "remove":
                    del pins[mode]
                elif action == "change":
                    pins[mode][1] = "a" * 64
                else:
                    pins[mode][0] += 1
                self.put(INVENTORY, changed)
                with self.subTest(mode=mode, action=action), self.assertRaisesRegex(GateError, "interop"):
                    source_graph(self.root, files, {INVENTORY})
        for action in ("missing", "wrong_proof", "other_args"):
            changed = deepcopy(inventory)
            variants = changed["groups"]["scenarios"][INTEROP_ENTRY]
            if action == "missing":
                variants.pop()
            elif action == "wrong_proof":
                variants[0]["proof"] = "ok=true"
            else:
                variants[0]["args"] = variants[1]["args"]
            changed["matrix_sha256"] = inventory_digest(changed["groups"]["scenarios"])
            self.put(INVENTORY, changed)
            with self.subTest(action=action), self.assertRaisesRegex(GateError, "interop"):
                source_graph(self.root, files, {INVENTORY})
        self.put(INVENTORY, inventory)
        for name, text in INTEROP_FILES.items():
            source = self.root / name
            changed = text.replace("live", "other").replace("start", "other").replace("status", "other")
            self.assertNotEqual(text, changed)
            source.write_text(changed)
            with self.subTest(name=name), self.assertRaisesRegex(GateError, "interop"):
                source_graph(self.root, files, {INVENTORY})
            source.write_text(text)

    def test_full_inventory_must_match_the_entire_checkout(self):
        files, inventory = self.reviewed_scripts()
        (self.root / "LICENSE").write_text("fixture license")
        files.add("LICENSE")
        self.assertEqual(source_graph(self.root, files, {INVENTORY}), {INVENTORY})
        self.put("extra.mjs", "extra")
        for changed in (files - {"node.mjs"}, files | {"extra.mjs"}, files - {"helper"}):
            with self.assertRaisesRegex(GateError, "inventory differs"):
                source_graph(self.root, changed, {INVENTORY})
        inventory["groups"]["helpers"].append("node.mjs")
        self.put(INVENTORY, inventory)
        with self.assertRaisesRegex(GateError, "duplicate inventory"):
            source_graph(self.root, files, {INVENTORY})

    def test_full_inventory_reports_path_and_unit_drift_together(self):
        files, _ = self.reviewed_scripts()
        added = "scripts/qualification/gate/test_added.py"
        self.put(added, "unregistered")
        # A stale manual entry and new qualification tests must not mask
        # either a changed count or a same-count replacement in an existing unit.
        (self.root / "python.py").write_text("def test_unit(): pass\ndef test_new(): pass\n")
        (self.root / "node.mjs").write_text("test('renamed', () => {});\n")
        (self.root / "helper.rs").write_text("#[test] fn changed() {}\n")
        with self.assertRaises(GateError) as blocked:
            source_graph(self.root, files - {"manual.py"} | {added}, {INVENTORY})
        message = str(blocked.exception)
        for reason in ("missing=1, unregistered=1", "manual.py", added, "unit declarations differ",
                       "python.py", "node.mjs", "Rust test declarations"):
            self.assertIn(reason, message)

    def test_missing_units_do_not_read_local_files_or_print_unsafe_paths(self):
        files, inventory = self.reviewed_scripts()
        (self.root / "python.py").write_bytes(b"\xff")  # Present locally, absent from HEAD.
        (self.root / "node.mjs").write_text("test('renamed', () => {});\n")
        groups = inventory["groups"]
        for name in ("/private/outside.py", "../private/input.py", "unknown\n::error::private.py"):
            groups["python"][name] = groups["python"]["python.py"]
        groups["helpers"].extend(f"absent{index:04}.py" for index in range(1000))
        self.put(INVENTORY, inventory)
        with self.assertRaises(GateError) as blocked:
            source_graph(self.root, files - {"python.py"}, {INVENTORY})
        message = str(blocked.exception)
        self.assertIn("missing=1004, unregistered=0", message)
        self.assertIn("unit declarations differ: node.mjs", message)
        self.assertNotIn("private", message)
        self.assertNotIn("\n", message)
        self.assertLess(len(message), 2000)

    def test_public_recovery_peer_and_reconnect_cases_cannot_disappear(self):
        files, inventory = self.reviewed_scripts()
        for group in ("matrix_sources", "line_sources"):
            for name in inventory[group]:
                changed = deepcopy(inventory)
                del changed[group][name]
                self.put(INVENTORY, changed)
                with self.subTest(name=name), self.assertRaisesRegex(GateError, group):
                    source_graph(self.root, files, {INVENTORY})
        for name in inventory["matrix_cases"]:
            for invalid in (None, [0, "a" * 64], [True, "a" * 64], [1, "bad"]):
                changed = deepcopy(inventory)
                if invalid is None:
                    del changed["matrix_cases"][name]
                else:
                    changed["matrix_cases"][name] = invalid
                self.put(INVENTORY, changed)
                with self.subTest(name=name, pin=invalid), self.assertRaisesRegex(GateError, "matrix case"):
                    source_graph(self.root, files, {INVENTORY})
        for name in (*inventory["matrix_cases"], "crates/paseo-daemon/tests/queue_reconnect.mjs"):
            changed = deepcopy(inventory)
            scenarios = changed["groups"]["scenarios"]
            scenarios[name][0]["proof"] = "read-only"
            changed["matrix_sha256"] = inventory_digest(scenarios)
            self.put(INVENTORY, changed)
            with self.subTest(name=name), self.assertRaisesRegex(GateError, "matrix case|queue reconnect"):
                source_graph(self.root, files, {INVENTORY})

    def test_full_rejects_units_reclassified_as_helpers_or_diagnostics(self):
        files, inventory = self.reviewed_scripts()
        for kind, name in (("python", "python.py"), ("node", "node.mjs")):
            changed = deepcopy(inventory)
            groups = changed["groups"]
            pin = groups[kind].pop(name)
            other = "node" if kind == "python" else "python"
            # Keep a nonempty unit group so the path and category checks still pass.
            extra = "other-" + name
            (self.root / extra).write_bytes((self.root / name).read_bytes())
            groups[kind][extra] = pin
            groups[other][name] = pin
            self.put(INVENTORY, changed)
            with self.assertRaisesRegex(GateError, "wrong unit test language"):
                source_graph(self.root, files | {extra}, {INVENTORY})
            del groups[other][name]
            groups["helpers"].append(name)
            self.put(INVENTORY, changed)
            with self.assertRaisesRegex(GateError, "unclassified"):
                source_graph(self.root, files | {extra}, {INVENTORY})
            groups["helpers"].remove(name)
            groups["manual"][name] = "diagnostic"
            if kind == "python":
                changed["manual_python"][name] = ["test_unit"]
            else:
                (self.root / name).write_text("import { test } from 'node:test'; test('unit', () => {});")
            self.put(INVENTORY, changed)
            with self.assertRaisesRegex(GateError, "unreviewed manual|unclassified Node"):
                source_graph(self.root, files | {extra}, {INVENTORY})

    def test_full_checks_reviewed_diagnostics_and_tool_declarations_without_imports(self):
        files, inventory = self.reviewed_scripts()
        for kind in ("manual", "aggregate"):
            for reason in (None, "", "  ", True):
                changed = deepcopy(inventory)
                changed["groups"][kind][kind + ".py"] = reason
                self.put(INVENTORY, changed)
                with self.assertRaisesRegex(GateError, "justification"):
                    source_graph(self.root, files, {INVENTORY})
        tool = "scripts/invariant_mutation/batch.py"
        probe = "scripts/restart_perf/test_profile_reads.py"
        for name in (tool, probe):
            (self.root / name).parent.mkdir(parents=True)
            files.add(name)
        (self.root / tool).write_text("def test_file(case): pass\n")
        (self.root / probe).write_text("raise AssertionError('must not import')\nclass ReadCounters:\n"
                                      "    def test_offsets_lengths_and_thread_scope(self): pass\n"
                                      "    def test_pinned_projected_tail(self): pass\n")
        inventory["groups"]["helpers"].append(tool)
        inventory["groups"]["manual"][probe] = "privileged perf tracepoints"
        inventory["manual_python"][probe] = [
            "ReadCounters.test_offsets_lengths_and_thread_scope", "ReadCounters.test_pinned_projected_tail"]
        for value in (None, {}, {probe: ["ReadCounters.test_other"]}):
            self.put(INVENTORY, inventory | {"manual_python": value})
            with self.assertRaisesRegex(GateError, "unreviewed manual"):
                source_graph(self.root, files, {INVENTORY})
        self.put(INVENTORY, inventory)
        self.assertEqual(source_graph(self.root, files, {INVENTORY}), {INVENTORY})
        for name in (probe, tool):
            path = self.root / name
            original = path.read_text()
            path.write_text(original + "def test_extra(): pass\n")
            with self.assertRaisesRegex(GateError, "unclassified Python"):
                source_graph(self.root, files, {INVENTORY})
            path.write_text(original)

    def test_full_inventory_covers_conditional_qualification_tests_without_imports(self):
        name = "scripts/qualification/load/test_sample.py"
        files, inventory = self.reviewed_scripts()
        files.add(name)
        (self.root / name).parent.mkdir(parents=True)
        module = ("raise AssertionError('must not import test code')\nclass Sample:\n"
                  "    def test_base(self): pass\n    if PROCESS_CHECKS:\n"
                  "        def test_accounting(self): pass\n")
        (self.root / name).write_text(module)
        for ids in (["Sample.test_base"], ["Sample.test_base", "Sample.test_other"],
                    ["Sample.test_accounting", "Sample.test_base"]):
            pin = hashlib.sha256(json.dumps(ids).encode()).hexdigest()
            inventory["groups"]["python"][name] = [len(ids), pin]
            self.put(INVENTORY, inventory)
            if "Sample.test_accounting" in ids:
                self.assertEqual(source_graph(self.root, files, {INVENTORY}), {INVENTORY})
            else:
                with self.assertRaisesRegex(GateError, "unit declarations differ"):
                    source_graph(self.root, files, {INVENTORY})
        (self.root / name).write_text(module + "    def test_base(self): pass\n")
        with self.assertRaisesRegex(GateError, "unit declarations differ"):
            source_graph(self.root, files, {INVENTORY})

    def test_unit_inventory_reconstructs_both_historical_python_calls_and_node_loops(self):
        python = "scripts/tests/test_parity_lists.py"
        node = "scripts/sdk_folder/lifecycle.test.mjs"
        for name in (python, node):
            (self.root / name).parent.mkdir(parents=True)
        method = "test_age_is_volatile_but_not_presence"
        module = "class DesignTests:\n" + f"    def {method}(self): pass\n" * 2
        (self.root / python).write_text(module)
        py_ids = ["DesignTests." + method + suffix for suffix in ("", "_first")]
        js = ("throw Error('must never execute');\n"
              "boundedTest('plain', run);\n"
              "for (const interrupt of [true, false]) {\n"
              "  test(`after ${interrupt ? 'SIGTERM' : 'a stalled daemon'}`, run);\n}\n"
              "for (const mode of ['fixture', 'side-drift']) {\n"
              "  const skip = false;\n"
              "  test(`on ${mode}`, {skip}, run);\n}\n")
        js_ids = ["after SIGTERM", "after a stalled daemon", "on fixture", "on side-drift", "plain"]
        groups = {"python": {python: [2, inventory_digest(py_ids)]}, "node": {node: [5, inventory_digest(js_ids)]}}
        inventory = {"groups": groups}
        (self.root / node).write_text(js)
        files = {python, node}
        self.assertEqual(unit_cases(self.root, inventory, files), {"python:" + python: py_ids, "node:" + node: js_ids})
        for altered in (js.replace("side-drift", "other"), js.replace("side-drift", "fixture"),
                        js.replace("true, false", "true"), js.replace("${mode}", "${other}"),
                        js.replace("'plain'", "dynamic()"), js.replace("plain", "substitute")):
            (self.root / node).write_text(altered)
            with self.assertRaises(GateError):
                unit_cases(self.root, inventory, files)
        (self.root / node).write_text(js)
        for altered in (module.replace(method, "test_other", 1), "".join(module.splitlines(True)[:2])):
            (self.root / python).write_text(altered)
            with self.assertRaisesRegex(GateError, "unit declarations differ"):
                unit_cases(self.root, inventory, files)

    def test_full_tool_lock_must_cover_exact_public_fixtures(self):
        path = f"{FULL}/package-lock.json"
        manifest = f"{FULL}/package.json"
        package = {"dependencies": FULL_TOOLS, "engines": {"node": "26.13.1"},
                   "optionalDependencies": OPENCODE_PACKAGES}
        self.put(manifest, package)
        (self.root / FULL_NODE).write_text("26.13.1\n")
        entries = {"": package}
        for cpu, integrity in OPENCODE_INTEGRITY.items():
            name = "opencode-linux-" + cpu
            version = OPENCODE_PACKAGES[name]
            entries["node_modules/" + name] = {
                "version": version, "cpu": [cpu], "os": ["linux"], "integrity": integrity, "optional": True,
                "resolved": f"https://registry.npmjs.org/{name}/-/{name}-{version}.tgz"}
        for name, version in FULL_TOOLS.items():
            entries["node_modules/" + name] = {"version": version, "integrity": "sha512-" + "A" * 86 + "==",
                                               "resolved": "https://registry.npmjs.org/tool.tgz"}
        self.put(path, {"packages": entries})
        files = {path, manifest, FULL_NODE}
        self.assertEqual(source_graph(self.root, files, files), files)
        for engines in (None, {}, {"node": "26.x"}, {"node": "26.13.2"}, {"node": "26.13.1", "npm": "*"}):
            changed = {"dependencies": FULL_TOOLS, "optionalDependencies": OPENCODE_PACKAGES}
            if engines is not None:
                changed["engines"] = engines
            for name in (manifest, path):
                self.put(manifest, changed if name == manifest else package)
                self.put(path, {"packages": entries | {"": changed if name == path else package}})
                with self.subTest(name=name, engines=engines), self.assertRaisesRegex(GateError, "disagrees"):
                    source_graph(self.root, files, {path})
        self.put(manifest, package)
        self.put(path, {"packages": entries})
        with self.assertRaisesRegex(GateError, "untracked"):
            source_graph(self.root, files - {FULL_NODE}, {path})
        (self.root / FULL_NODE).write_text("26.13.2\n")
        with self.assertRaisesRegex(GateError, "disagrees"):
            source_graph(self.root, files, files)
        (self.root / FULL_NODE).write_text("26.13.1\n")
        for name in OPENCODE_PACKAGES:
            key = "node_modules/" + name
            for field, bad in (("cpu", []), ("os", ["darwin"]), ("optional", False), ("version", "latest"),
                               ("resolved", "https://registry.npmjs.org/unrelated.tgz"),
                               ("integrity", "sha512-" + "A" * 86 + "==")):
                self.put(path, {"packages": entries | {key: entries[key] | {field: bad}}})
                with self.subTest(name=name, field=field), self.assertRaisesRegex(GateError, "OpenCode archive"):
                    source_graph(self.root, files, files)
            self.put(path, {"packages": {k: v for k, v in entries.items() if k != key}})
            with self.assertRaisesRegex(GateError, "OpenCode archive"):
                source_graph(self.root, files, files)
        for name in FULL_TOOLS:
            key = "node_modules/" + name
            for patch in ({"version": "latest"}, {"resolved": "file:local"}, {"integrity": ""}):
                self.put(path, {"packages": entries | {key: entries[key] | patch}})
                with self.assertRaisesRegex(GateError, "fixture versions|registry"):
                    source_graph(self.root, files, files)

    def test_full_runtime_uses_smoke_archive_and_supervision_modules(self):
        bundle, supervise = (f"scripts/qualification/smoke/{name}.py" for name in ("bundle", "supervise"))
        files = {FULL_RUNTIME, bundle, supervise}
        self.assertTrue(files <= SUITE_INPUTS["full"])
        for name in files:
            self.put(name, "helper")
        (self.root / FULL_RUNTIME).write_text("import bundle\nfrom supervise import check\n")
        self.assertEqual(source_graph(self.root, files, {FULL_RUNTIME}), files)
        for missing in (bundle, supervise):
            with self.subTest(missing=missing), self.assertRaises(GateError):
                source_graph(self.root, files - {missing}, {FULL_RUNTIME})

    def test_full_cli_ownership_rewrite_requires_public_rust_inputs(self):
        cli = "crates/paseo-cli/tests/lifecycle.rs"
        identity = "crates/paseo-cli/tests/lifecycle/agent_identity.rs"
        helper = f"{FULL}/lifecycle.rs"
        files = {FULL_RUNTIME, cli, identity, helper}
        pins = {name: (self.put(name, name), ("case",)) for name in (cli, identity)}
        self.put(helper, "helper")
        include = f'#[path = "../../../{helper}"]\nmod owned;\n'.encode()
        runtime = self.root / FULL_RUNTIME
        loader = f"def lifecycle_owners(path, data):\n    data += {include!r}\n"
        table = f"CLI_CRASH = {pins!r}\n"
        runtime.write_text(table + loader + "raise AssertionError('do not import')\n")
        self.assertEqual(source_graph(self.root, files, {FULL_RUNTIME}), files)
        for name in (cli, identity, helper):
            with self.subTest(untracked=name), self.assertRaisesRegex(GateError, name):
                source_graph(self.root, files - {name}, {FULL_RUNTIME})
            path = self.root / name
            original = path.read_bytes()
            path.write_bytes(b"" if name == helper else original + b"\n")
            with self.subTest(drift=name), self.assertRaisesRegex(GateError, name):
                source_graph(self.root, files, {FULL_RUNTIME})
            path.unlink()
            path.symlink_to(runtime)
            with self.subTest(link=name), self.assertRaisesRegex(GateError, name):
                source_graph(self.root, files, {FULL_RUNTIME})
            path.unlink()
            path.write_bytes(original)
        for invalid in (table, loader, table * 2 + loader, table.replace(identity, cli) + loader,
                        table.replace(identity, "/private/other.rs") + loader,
                        table + loader.replace("data +=", "unused ="),
                        table + loader.replace(helper, "/private/other.rs")):
            runtime.write_text(invalid)
            with self.subTest(invalid=invalid), self.assertRaises(GateError) as refusal:
                source_graph(self.root, files, {FULL_RUNTIME})
            self.assertNotIn("private", str(refusal.exception))

    def test_catalog_commands_follow_the_product_runner_and_its_imports(self):
        self.assertIn(PLAN_EXPORT, SUITE_INPUTS["full"])
        self.assertIn(REPORT_AUDIT, SUITE_INPUTS["full"])
        runner = "scripts/product_cases/run.py"
        helper = f"{COMMON}/obligations.py"
        files = {PLAN_EXPORT, REPORT_AUDIT, runner, helper}
        for name, body in ((PLAN_EXPORT, "import run"), (REPORT_AUDIT, "import run"),
                           (runner, "import obligations"), (helper, "pass"),
                           ("scripts/run.py", "import unrelated"), (f"{CATALOG}/run.py", "import unrelated")):
            path = self.root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(body)
        tracked = files | {"scripts/run.py", f"{CATALOG}/run.py"}
        self.assertEqual(source_graph(self.root, tracked, {PLAN_EXPORT, REPORT_AUDIT}), files)
        with self.assertRaisesRegex(GateError, "obligations"):
            source_graph(self.root, tracked - {helper}, {PLAN_EXPORT})
        with self.assertRaisesRegex(GateError, "export_plan.py"):
            source_graph(self.root, tracked - {PLAN_EXPORT}, {PLAN_EXPORT})

    def test_product_project_imports_require_the_tracked_namespace(self):
        root = "scripts/product_cases/projects"
        sdk, cli = f"{COMMON}/sdk.py", f"{COMMON}/cli_list.py"
        sources = {sdk: "from projects.plan import specs", cli: "from projects import cli_journeys",
                   f"{root}/plan.py": "specs = []", f"{root}/cli_journeys.py": "from . import cli_actions, fixtures",
                   f"{root}/cli_actions.py": "from projects.cli_journeys import main", f"{root}/fixtures.py": "pass"}
        decoys = {f"{base}/projects/{file}" for base in ("scripts", COMMON) for file in ("plan.py", "cli_journeys.py")}
        for name, body in (sources | dict.fromkeys(decoys, "import unrelated")).items():
            path = self.root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(body)
        files = set(sources) | decoys
        self.assertEqual(source_graph(self.root, files, {sdk, cli}), set(sources))
        for absent in set(sources) - {sdk, cli}:
            with self.subTest(absent=absent), self.assertRaisesRegex(GateError, "import not present"):
                source_graph(self.root, files - {absent}, {sdk, cli})

    def test_repinning_loader_cannot_hide_missing_plan_or_package_metadata(self):
        for snapshot in PROFILES:
            pins, files, register = self.catalog(snapshot)
            packages = dict.fromkeys(PACKAGES, "a" * 64)
            for patch, reason in (({"schema_version": 2.0}, "schema"), ({"plan_sha256": None}, "plan digest"),
                                  ({"plan_sha256": "g" * 64}, "plan digest"),
                                  ({"packages": {key: val for key, val in packages.items() if key != "server"}}, "package"),
                                  ({"packages": packages | {"client": ""}}, "package"),
                                  ({"packages": packages | {"extra": "f" * 64}}, "package")):
                register(pins, **patch)
                with self.subTest(snapshot=snapshot, patch=patch), self.assertRaisesRegex(GateError, reason):
                    source_graph(self.root, files, {snapshot})

    def test_both_catalogs_follow_tracked_pins(self):
        for snapshot, (profile, _) in PROFILES.items():
            with self.subTest(profile=profile):
                pins, files, register = self.catalog(snapshot)
                fixture = "scripts/sdk_file/extra.mjs"
                pins["../../sdk_file/extra.mjs"] = self.put(fixture, "fixture")
                register(pins)
                with self.assertRaisesRegex(GateError, "untracked"):
                    source_graph(self.root, files, {snapshot})
                files.add(fixture)
                self.assertEqual(source_graph(self.root, files, {snapshot}), files)
                register({k: v for k, v in pins.items() if k != "history.json"})
                with self.assertRaisesRegex(GateError, "must cover history.json"):
                    source_graph(self.root, files, {snapshot})
                register(pins)
                self.put(fixture, "changed")
                with self.assertRaisesRegex(GateError, "catalog digest mismatch"):
                    source_graph(self.root, files, {snapshot})
                self.put(fixture, "fixture")
                register(pins | {"../../../../external": "0" * 64})
                with self.assertRaisesRegex(GateError, "invalid or duplicate"):
                    source_graph(self.root, files, {snapshot})
                del pins[f"{profile}/package-lock.json"]
                register(pins)
                with self.assertRaisesRegex(GateError, "both npm inputs"):
                    source_graph(self.root, files, {snapshot})

    def test_python_helpers_in_the_write_step_are_reviewed(self):
        for name in (".github/scripts/resolve_release_version.py", ".github/scripts/generate_release_notes.py"):
            with self.subTest(name=name):
                self.assertEqual(source_graph(ROOT, {name}, {name}), {name})
                path = self.root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("raise SystemExit(0)\n")
                with self.assertRaisesRegex(GateError, "unreviewed publisher"):
                    source_graph(self.root, {name}, {name})

    def test_valid_shell_is_not_a_reviewed_publisher(self):
        path = self.root / PUBLISH
        path.parent.mkdir(parents=True)
        path.write_text("#!/usr/bin/env bash\nexit 0\n")
        with self.assertRaisesRegex(GateError, "unreviewed publisher"):
            source_graph(self.root, {PUBLISH}, {PUBLISH})


if __name__ == "__main__":
    unittest.main(verbosity=2)
