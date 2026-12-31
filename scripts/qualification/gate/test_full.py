"""Offline full accounting and refusal of unverified summaries."""
from collections import namedtuple
from copy import deepcopy
from pathlib import Path
import tempfile
import hashlib
import importlib.util
import os
from unittest import mock
import json
import shutil
from types import SimpleNamespace
import unittest

from evidence import (ARCHES, ARTIFACTS, GateError, canonical, check_report_file, checkout_files, fingerprint,
                      full_ledger, read_record, validate_downloads)
from full_plan import (LOAD_GUARD, MANUAL_CASE, MANUAL_OWNER, MANUAL_SHARD, PRODUCTS, cargo_targets, check_history_export,
                       check_product_export, inventory_digest, native_audits, native_index, native_owners, script_cases,
                       shared_shards, target_pins)
from full_plan import export, export_category
from sources import INVENTORY
from test_gate import GateFixture, admit, producer_needs


# C's in-memory Observation shape. It is not a public JSON schema.
Observation = namedtuple("Observation", "shard exit_code executed outcomes")


class LedgerTests(unittest.TestCase):
    def test_oracle_source_selection_respects_explicit_mode_for_both_profiles(self):
        path = Path(__file__).resolve().parents[2] / "product_cases/common/oracle.py"
        spec = importlib.util.spec_from_file_location("catalog_oracle", path)
        oracle = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(oracle)
        with tempfile.TemporaryDirectory() as tmp, mock.patch.dict(os.environ), \
                mock.patch.object(shutil, "which", return_value="node"):
            mirror = Path(tmp) / "mirror"
            is_dir = Path.is_dir

            def deny_mirror(path):
                if path == mirror:
                    raise PermissionError
                return is_dir(path)

            for legacy, version in ((False, oracle.VERSION), (True, oracle.LEGACY_VERSION)):
                with self.subTest(version=version):
                    local = Path(tmp) / version
                    oracle.MIRROR = oracle.LEGACY_MIRROR = mirror
                    oracle.LOCAL = oracle.LEGACY_LOCAL = local
                    pins = {}
                    for name in oracle.PACKAGES:
                        package = local / name
                        package.mkdir(parents=True)
                        (package / "package.json").write_text(json.dumps(
                            {"name": "@getpaseo/" + name, "version": version}))
                        pins[name] = oracle.package_digest(package)

                    def resolve():
                        return oracle.resolve_oracle(pins, legacy=legacy)

                    with mock.patch.object(Path, "is_dir", deny_mirror):
                        os.environ["PRODUCT_CASES_ORACLE"] = "npm"
                        self.assertEqual(resolve(), ("node", local))
                        for invalid in ("", "auto"):
                            os.environ["PRODUCT_CASES_ORACLE"] = invalid
                            with self.assertRaisesRegex(ValueError, "must be mirror or npm"):
                                resolve()
                        os.environ["PRODUCT_CASES_ORACLE"] = "mirror"
                        with self.assertRaises(PermissionError):
                            resolve()
                    with self.assertRaisesRegex(ValueError, "missing Node or upstream tree"):
                        resolve()
                    del os.environ["PRODUCT_CASES_ORACLE"]
                    self.assertEqual(resolve(), ("node", local))
                    shutil.copytree(local, mirror)
                    self.assertEqual(resolve(), ("node", mirror))
                    os.environ["PRODUCT_CASES_ORACLE"] = "npm"
                    (local / "cli/extra").write_text("drift")
                    with self.assertRaisesRegex(ValueError, "source drift"):
                        resolve()
                    shutil.rmtree(mirror)

    def test_export_failure_identifies_profile_without_child_text_or_paths(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for filename, flags, profile, diagnostic, reason in (
                ("export_plan.py", ["--all"], "0.21.0",
                 "catalog export failed, upstream version or source drift: ", "upstream_inputs"),
                ("export_plan.py", ["--all", "--legacy"], "0.18.2",
                 "catalog export failed, CLI registration drift: ", "registration"),
                ("export_plan.py", ["--all"], "0.21.0",
                 "catalog export failed, cli registration export failed", "node_registration"),
                ("extension_plan.py", [], "extensions", "arbitrary ", "process"),
            ):
                with self.subTest(profile=profile):
                    script = root / filename
                    script.write_text("import sys\nprint('untrusted stdout')\n"
                                      f"print({diagnostic!r} + __file__, file=sys.stderr)\n"
                                      "raise SystemExit(2)\n")
                    with self.assertRaises(GateError) as raised:
                        export(root, Path(filename), *flags)
                    self.assertEqual(str(raised.exception),
                                     f"full: independent export failed profile={profile} exit=2 reason={reason}")
            for tag in (b"io_launch_busy", b"io_cleanup_not_empty", b"io_package_missing",
                        b"io_registration_files", b"io_catalog_other", b"io_history_denied"):
                record = b"catalog export failed, " + tag
                self.assertEqual(export_category(record + b"\n"), tag.decode())
                for extra in (b" private", b"\nsecond line", b"\xff", b"\n\n"):
                    self.assertEqual(export_category(record + extra), "io")
            self.assertEqual(export_category(b"catalog export failed, io_unknown_secret"), "io")
            self.assertEqual(export_category(b"catalog export failed, [Errno 2] private"), "io")
            script.write_text("print('{\"ok\":1}')\n")
            self.assertEqual(export(root, Path(filename)), {"ok": 1})

    def test_native_audits_require_the_planned_jobs_before_execution(self):
        def unexpected_run():
            self.fail("discovery must not run audits")

        jobs = {"sdk:doc:lib": unexpected_run, "rust:doc:lib": unexpected_run}
        plan = dict.fromkeys(jobs)
        self.assertEqual(native_audits(SimpleNamespace(audits=jobs)), (sorted(jobs), False))
        ledger = dict(audits=jobs, audit_plan=plan, planned_counts=unexpected_run)
        self.assertEqual(native_audits(SimpleNamespace(**ledger)), (sorted(plan), True))
        for fields in (dict(audits=jobs, audit_plan=plan), dict(audits=jobs, planned_counts=unexpected_run),
                       ledger | dict(audit_plan=jobs), ledger | dict(audits={"sdk:doc:lib": unexpected_run}),
                       ledger | dict(audits=jobs | {"rust:doc:extra": unexpected_run}),
                       ledger | dict(audit_plan={"sdk:doc:lib": None, "rust:doc:other": None}),
                       ledger | dict(audits=plan.copy())):
            with self.subTest(fields=fields), self.assertRaisesRegex(GateError, "native audit"):
                native_audits(SimpleNamespace(**fields))

    def test_both_exports_must_bind_every_historical_behavior_to_its_source(self):
        name = "20261216-047d08-agent-recovery"
        source = f"bug-{name}.md"
        history = dict(versions=["0.21.0", "0.18.2"], sources_sha256={source: "a" * 64},
                       regressions=[[name, "agents", "inspect", "recover"]])
        for version, prefix in (("0.21.0", ""), ("0.18.2", "legacy:")):
            tag = "v0182" if prefix else "v021"
            case = f"rp13b.agents.history.bug-20261216-047d08.recover.{tag}.r1"
            row = dict(behavior_id=prefix + "history:bug-20261216-047d08", source=source,
                       domain="agents", anchor=prefix + "cli:inspect", cases=[], pending_case_ids={"replay:recover": case})
            ordinary = dict(behavior_id=prefix + "cli:inspect", domain="agents")
            for valid in (row, dict(row, cases=[{"case_id": case}], pending_case_ids={})):
                check_history_export(history, {"behaviors": [ordinary, valid]}, version)
            for anchors in ([], [dict(ordinary, domain="projects")]):
                with self.assertRaisesRegex(GateError, "historical CLI anchor"):
                    check_history_export(history, {"behaviors": [*anchors, row]}, version)
            for bad in ([], [row, row], [dict(row, source="private.md")], [dict(row, domain="projects")],
                        [dict(row, behavior_id=prefix + "history:bug-20261216-000000")],
                        [dict(row, anchor=prefix + "cli:other")], [dict(row, pending_case_ids={}, reference_only=[{}])]):
                with self.subTest(version=version, rows=len(bad)), self.assertRaisesRegex(GateError, "historical"):
                    check_history_export(history, {"behaviors": [ordinary, *bad]}, version)
            for change in (dict(versions=[version]), dict(regressions=[]), dict(regressions=[[]]),
                           dict(regressions=history["regressions"] * 2), dict(sources_sha256={"other": "a" * 64})):
                with self.assertRaisesRegex(GateError, "historical"):
                    check_history_export(history | change, {"behaviors": [row]}, version)

    def test_each_history_step_must_be_pending_or_executable_under_its_reserved_id(self):
        source = "bug-20261216-047d08-agent-recovery.md"
        history = dict(versions=["0.21.0", "0.18.2"], sources_sha256={source: "a" * 64},
                       regressions=[["20261216-047d08-agent-recovery", "agents", "inspect", "restart", "query"]])
        for version, prefix, tag in (("0.21.0", "", "v021"), ("0.18.2", "legacy:", "v0182")):
            first, second = [f"rp13b.agents.history.bug-20261216-047d08.{step}.{tag}.r1" for step in ("restart", "query")]
            anchor = prefix + "cli:inspect"
            cli = dict(behavior_id=anchor, domain="agents", cases=[],
                       pending_case_ids={"read": f"rp13b.agents.pending.cli%3Ainspect@read.{tag}.r1"},
                       reference_only=[dict(gap="read", related=[], case_id=f"rp13b.agents.inspect.ref.{tag}.r1")])
            replay = dict(behavior_id=prefix + "history:bug-20261216-047d08", source=source, domain="agents",
                          anchor=anchor, cases=[dict(case_id=first, related=[anchor])], reference_only=[],
                          pending_case_ids={"replay:query": second})

            def check(row=replay, ordinary=cli):
                check_product_export(history, {"behaviors": [ordinary, row]}, version)

            check()
            check(dict(replay, cases=[*replay["cases"], dict(case_id=second, related=[])], pending_case_ids={}))
            for pending in ({}, {"replay:restart": second}, {"replay:other": second}, {"replay:query": first},
                            {"replay:query": second, "replay:restart": first}):
                with self.subTest(version=version, pending=pending), self.assertRaises(GateError):
                    check(dict(replay, pending_case_ids=pending))
            for changes in (dict(case_id=second), dict(case_id=first.replace("agents", "projects")),
                            dict(case_id=first.replace(tag, "v099")), dict(related=[prefix + "cli:missing"])):
                with self.subTest(version=version, changes=changes), self.assertRaises(GateError):
                    check(dict(replay, cases=[replay["cases"][0] | changes]))
            for changes in (dict(pending_case_ids={}, reference_only=[]), dict(pending_case_ids={"read": second}),
                            dict(reference_only=[dict(cli["reference_only"][0], gap="absent")])):
                with self.subTest(version=version, changes=changes), self.assertRaises(GateError):
                    check(ordinary=cli | changes)

    def test_native_ignore_ownership_requires_exactly_one_binding_per_source(self):
        sources = {"lib.rs#fixture": "offline fixture", "other.rs#fixture": "historical"}
        run = ["rust:lib:lib:lib#tests::fixture", "run"]
        manual = ["sdk:client:lib:client#fixture", "manual"]
        good = dict(zip(sources, [run, manual]))
        self.assertEqual(native_owners(dict(ignored=sources, owners=good)), dict(good.values()))
        for other in (run, [], [manual[0]], [manual[0], ""], [manual[0], "run "], [manual[0], True],
                      ["python:lib#fixture", "run"], ["sdk:client:lib:client#different", "run"], ["sdk:client:lib:client", "run"]):
            with self.subTest(other=other), self.assertRaisesRegex(GateError, "native ignore"):
                native_owners(dict(ignored=sources, owners=good | {"other.rs#fixture": other}))
        for owners in (None, {}, {"lib.rs#fixture": run}, good | {"extra.rs#fixture": run}):
            with self.assertRaisesRegex(GateError, "native ignore"):
                native_owners(dict(ignored=sources, owners=owners))

    def test_portable_counts_come_from_the_reviewed_matrix(self):
        inventory = deepcopy(GateFixture.inventory)
        inventory["groups"]["scenarios"].update({
            "tests/e2e_node_compat.mjs": [{"id": "daemon", "proof": "interop"}],
            "matrix.py": [{"id": "default", "proof": "matrix"}],
            "lines.py": [{"id": "first", "proof": "named-lines"}, {"id": "next", "proof": "named-lines"}],
        })
        inventory.update(interop_checks={"daemon": [28, "a" * 64]}, matrix_cases={"matrix.py": [13, "b" * 64]})
        expected = shared_shards(inventory)
        self.assertEqual(len(expected), 9)
        for shard, count in (("tests/e2e_node_compat.mjs:daemon", 28), ("matrix.py:default", 13),
                             ("lines.py:first", None), ("lines.py:next", None)):
            key = hashlib.sha256(("scenario:" + shard).encode()).hexdigest()
            self.assertEqual(expected[key], (count, None))
        for invalid in (False, 0, -1, 1.0, "1"):
            inventory["matrix_cases"]["matrix.py"][0] = invalid
            with self.assertRaisesRegex(GateError, "inventory count"):
                shared_shards(inventory)

    def test_independent_plan_and_observations(self):
        plan = {"python": ("alpha", "beta"), "node": ("gamma",)}
        py = Observation("python", 0, 2, (("beta", "passed"), ("alpha", "passed")))
        js = Observation("node", 0, 1, (("gamma", "passed"),))
        def digest(name):
            return hashlib.sha256(name.encode()).hexdigest()

        ledger = {digest(key): sorted(map(digest, ids)) for key, ids in plan.items()}
        self.assertEqual(full_ledger(plan, [js, py], 3), ledger)
        for change, runs, total, reason in (
            ({}, [js], 1, "incomplete case count"),
            ({"node": ()}, [py], 2, "empty shard"),
            ({"node": ("alpha",)}, [py, js], 3, "duplicate case"),
            ({}, [py], 3, "missing shard"),
            ({}, [py, js, js], 3, "duplicate shard"),
            ({}, [py, js._replace(shard="other")], 3, "unexpected"),
            ({}, [py._replace(exit_code=1), js], 3, "process failed"),
            ({}, [py._replace(exit_code=False), js], 3, "process failed"),
            ({}, [py, js._replace(executed=True)], 3, "count mismatch"),
            ({}, [py._replace(executed=1), js], 3, "count mismatch"),
            ({}, [py._replace(executed=1, outcomes=py.outcomes[:1]), js], 3, "IDs differ"),
            ({}, [py._replace(outcomes=py.outcomes[:1] * 2), js], 3, "IDs differ"),
            ({}, [py._replace(outcomes=(py.outcomes[0], *js.outcomes)),
                  js._replace(outcomes=py.outcomes[1:])], 3, "IDs differ"),
        ):
            with self.subTest(reason=reason, runs=runs), self.assertRaisesRegex(GateError, reason):
                full_ledger(plan | change, runs, total)
        for state in ("failed", "skipped", "cancelled", "unsupported", "timeout"):
            with self.subTest(state=state), self.assertRaisesRegex(GateError, "non-passing"):
                full_ledger(plan, [py, js._replace(outcomes=(("gamma", state),))], 3)


class FullEvidenceTests(GateFixture):
    def contract(self):
        plan = dict(reports_plan_counts=True, discovery={"unit_cases": 2, "scenario_cases": 1, "inventory_sha256": "d" * 64},
                    exclusions={"helper.py": "manual"},
                    ignores={"rust:lib:lib:lib#driver": "manual"}, audits=["rust:doc:lib", "sdk:doc:client"],
                    notes={name: dict(exit_code=0, export_exit=0, audit_exit=0, history_drift_count=0,
                                      history_changes={k: dict(count=0, ids=[]) for k in ("added", "missing", "changed")},
                                      history_drift=[], pending=[], plan_sha256="c" * 64, reference_only=1,
                                      open_extensions=0) for name in PRODUCTS})
        plan["notes"][PRODUCTS[0]]["extensions"] = 1
        names = ["python:test.py", "node:test.mjs", "scenario:driver.py:default", "rust:lib:lib:lib", "sdk:client:lib:client", *PRODUCTS]
        plan["cases"] = {name: [name + "#test"] for name in names}
        plan["cases"][PRODUCTS[0]].append(PRODUCTS[0] + "#extension")
        report = read_record(self.base / f"raw-{self.native}-full.json")
        report.update(scope="ci", complete=True, binary_sha256=hashlib.sha256(self.binary).hexdigest(), errors=[], first_failure=None,
                      planned_shards=len(plan["cases"]), planned_audits=len(plan["audits"]),
                      **{k: deepcopy(plan[k]) for k in ("discovery", "exclusions", "ignores", "notes")},
                      audits=[dict(shard=name, exit_code=0, executed=0) for name in reversed(plan["audits"])],
                      shards=[dict(shard=name, cases=dict.fromkeys(ids, "passed"), expected=len(ids),
                                   events=len(ids), extra_events=0, executed=len(ids), exit_code=0)
                              for name, ids in plan["cases"].items()])
        report["notes"].update({"rust:doc": {"cargo_exit_code": 0}, "sdk:doc": {"cargo_exit_code": 0}})
        report["executed"] = report["total"] = report["passed"] = sum(map(len, plan["cases"].values()))
        return plan, report

    def sign(self, plan, report):
        arch = self.native
        raw, out = self.root / "raw.json", self.root / "out.json"
        raw.write_text(json.dumps(report))
        check_report_file(self.inputs / f"package-{arch}", arch, self.batch, "full", raw, out, self.pins, full_plan=plan)
        return read_record(out)

    def test_full_signer_keeps_only_the_verified_hashes(self):
        plan, report = self.contract()
        compact = self.sign(plan, report)
        digest = lambda value: hashlib.sha256(value.encode()).hexdigest()
        self.assertEqual(compact["passed_by_shard"], {digest(k): sorted(map(digest, v))
                                                     for k, v in plan["cases"].items()})
        self.assertEqual(compact["report_sha256"], digest(json.dumps(report)))
        self.assertEqual(compact["inventory_sha256"], "d" * 64)
        self.assertEqual(compact["native_shards"], {"rust": [digest("rust:lib:lib:lib")],
                                                    "sdk": [digest("sdk:client:lib:client")]})
        self.assertEqual(compact["empty_targets"], {"rust": [digest("rust:doc:lib")], "sdk": [digest("sdk:doc:client")]})
        self.assertFalse({"notes", "shards", "discovery", "exclusions", "audits", "complete",
                          "planned_shards", "planned_audits", "reports_plan_counts"} & compact.keys())
        for shard in plan["cases"]:
            self.assertNotIn(shard, json.dumps(compact))

    def test_cargo_metadata_binds_nonempty_empty_and_architecture_specific_targets(self):
        plan, _ = self.contract()
        pins = target_pins(self.repo, self.metadata)
        index = native_index(plan, pins)
        self.assertEqual(set(index), {"native_shards", "empty_targets"})
        self.assertEqual({kind: len(ids) for kind, ids in index["native_shards"].items()}, {"rust": 1, "sdk": 1})
        self.assertEqual({kind: len(ids) for kind, ids in index["empty_targets"].items()}, {"rust": 1, "sdk": 1})
        for mutate in (
            lambda changed: changed["audits"].pop(),
            lambda changed: changed["cases"].pop("sdk:client:lib:client"),
            lambda changed: changed["cases"].update({"sdk:client:lib:replacement": ["replacement#case"]}),
            lambda changed: changed["audits"].append("rust:doc:replacement"),
        ):
            changed = deepcopy(plan)
            mutate(changed)
            with self.assertRaisesRegex(GateError, "native targets"):
                native_index(changed, pins)
        altered = deepcopy(pins)
        altered["sdk"] = "f" * 64
        with self.assertRaisesRegex(GateError, "native targets"):
            native_index(plan, altered)

        files = checkout_files(self.repo)
        rust = read_record(self.metadata / "rust.json")
        rust["packages"][0]["targets"][0]["src_path"] = str(self.base / "outside.rs")
        with self.assertRaisesRegex(GateError, "foreign Cargo target"):
            cargo_targets(self.repo, "rust", rust, files)
        rust = read_record(self.metadata / "rust.json")
        rust["workspace_members"].append("missing-member")
        with self.assertRaisesRegex(GateError, "invalid Cargo workspace"):
            cargo_targets(self.repo, "rust", rust, files)

    def test_historical_driver_requires_both_listings_and_only_the_arm_guard(self):
        plan, report = self.contract()
        case = MANUAL_SHARD + "#" + MANUAL_CASE
        plan["ignores"][case] = report["ignores"][case] = MANUAL_OWNER
        guard = MANUAL_SHARD + "#" + LOAD_GUARD
        listed = [LOAD_GUARD, MANUAL_CASE] if self.native == "aarch64" else []
        if listed:
            plan["cases"][MANUAL_SHARD] = [guard]
            report["planned_shards"] += 1
            report["shards"].append(dict(shard=MANUAL_SHARD, cases={guard: "passed"}, expected=1, events=1,
                                         extra_events=0, executed=1, exit_code=0))
            for field in ("executed", "total", "passed"):
                report[field] += 1
        other = [] if listed else [MANUAL_CASE]
        note = dict(manual=[MANUAL_CASE], listed=listed, ignored=[MANUAL_CASE] if listed else [],
                    list_exit=0, ignore_list_exit=0)
        path = self.inputs / f"package-{self.native}/build.json"
        receipt = read_record(path)
        targets = [fingerprint(s) for s in ("rust:lib:lib:lib", "rust:doc:lib", MANUAL_SHARD)]
        receipt["target_sha256"]["rust"] = fingerprint(canonical(sorted(targets)))
        path.write_text(canonical(receipt))
        self.pins = self.pins | {path.parent.name: fingerprint(canonical(receipt))}
        bad = [dict(manual=[MANUAL_CASE], ignored=other, list_exit=0),
               *(note | change for change in (dict(listed=other, ignored=other), dict(listed=other),
                 dict(ignored=other), dict(listed=[MANUAL_CASE]), dict(ignored=[LOAD_GUARD]),
                 dict(list_exit=1), dict(ignore_list_exit=-1), dict(ignore_list_exit=False),
                 dict(manual=[]), dict(executed=1))),
               *({k: v for k, v in note.items() if k != field} for field in note)]
        for changed in bad:
            plan["notes"][MANUAL_SHARD] = report["notes"][MANUAL_SHARD] = changed
            with self.subTest(note=changed), self.assertRaisesRegex(GateError, "historical load listing"):
                self.sign(plan, report)
        plan["notes"][MANUAL_SHARD] = report["notes"][MANUAL_SHARD] = note
        for ids in ([], [case], [guard + "_changed"], [guard, case]):
            changed = deepcopy(plan)
            changed["cases"][MANUAL_SHARD] = ids
            with self.subTest(ids=ids), self.assertRaisesRegex(GateError, "historical load guard"):
                native_index(changed, receipt["target_sha256"])
        proof = self.sign(plan, report)
        self.assertEqual(proof["manual_listing_sha256"], fingerprint(canonical(note)))
        self.assertEqual(proof["passed_by_shard"].get(fingerprint(MANUAL_SHARD)),
                         [fingerprint(guard)] if listed else None)
        self.assertNotIn(fingerprint(MANUAL_SHARD), proof["empty_targets"]["rust"])
        self.assertEqual(proof["total"], report["total"])

    def test_native_targets_may_have_cases_on_only_one_runner(self):
        # Same metadata on both builds. Only one libtest listing has an SDK doctest.
        path = self.inputs / "checks-aarch64-full/evidence.json"
        report = read_record(path)
        key = report["empty_targets"]["sdk"].pop()
        report["native_shards"]["sdk"] = sorted([*report["native_shards"]["sdk"], key])
        report["passed_by_shard"][key] = [fingerprint("sdk:doc:client#native_only")]
        report["passed"] += 1
        report["total"] += 1
        path.write_text(canonical(report))
        pins = producer_needs(self.inputs)
        records, digest = validate_downloads(self.root, self.batch, pins, publish=False)
        jobs = self.publisher(digest) | pins
        self.assertEqual(validate_downloads(self.root, self.batch, jobs, publish=True), (records, digest))

    def test_full_requires_final_report_even_when_all_case_counts_match(self):
        plan, report = self.contract()
        incomplete = report.copy()
        del incomplete["complete"]
        with self.assertRaisesRegex(GateError, "completed report"):
            self.sign(plan, incomplete)
        for change in (dict(complete=False), dict(complete=1), dict(complete=None), dict(stage="executing"),
                       dict(stage=None), dict(active=None), dict(active="rust:doc:lib")):
            with self.subTest(change=change), self.assertRaisesRegex(GateError, "full:"):
                self.sign(plan, report | change)
        self.assertFalse((self.root / "out.json").exists())

    def test_full_binds_both_terminal_counts_to_the_preflight_plan(self):
        plan, report = self.contract()
        for key, rows in (("planned_shards", "shards"), ("planned_audits", "audits")):
            n = len(report[rows])
            for value in (None, False, True, float(n), str(n), 0, -1, n - 1, n + 1):
                with self.subTest(key=key, value=value), self.assertRaisesRegex(GateError, key):
                    self.sign(plan, report | {key: value})
            with self.assertRaisesRegex(GateError, key):
                self.sign(plan, {k: v for k, v in report.items() if k != key})
            with self.assertRaisesRegex(GateError, key):
                self.sign(plan, report | {key: n - 1, rows: report[rows][1:]})
        for flag in (None, 1, 0, "true"):
            with self.assertRaisesRegex(GateError, "independent plan"):
                self.sign(plan | dict(reports_plan_counts=flag), report)
        counts = {"planned_shards", "planned_audits"}
        old = {k: v for k, v in report.items() if k not in counts}
        with self.assertRaisesRegex(GateError, "planned_shards"):
            self.sign(plan, old)
        public = plan | dict(reports_plan_counts=False)
        for extra in (report, *(old | {k: report[k]} for k in counts)):
            with self.assertRaisesRegex(GateError, "checkpoint field"):
                self.sign(public, extra)
        with self.assertRaisesRegex(GateError, "empty-target audits"):
            self.sign(public, old | dict(audits=old["audits"][1:]))
        self.assertFalse((self.root / "out.json").exists())
        self.assertTrue(self.sign(public, old)["ok"])

    def test_doctest_exit_codes_only_come_from_the_terminal_report(self):
        plan, report = self.contract()
        for name in ("rust:doc", "sdk:doc"):
            for replacement in (None, {}, {"cargo_exit_code": 1}, {"cargo_exit_code": False},
                                {"cargo_exit_code": 0.0}, {"cargo_exit_code": 0, "skipped": 1}):
                altered = deepcopy(report)
                if replacement is None:
                    del altered["notes"][name]
                else:
                    altered["notes"][name] = replacement
                with self.subTest(name=name, value=replacement), self.assertRaisesRegex(GateError, "notes"):
                    self.sign(plan, altered)
            prefilled = deepcopy(plan)
            prefilled["notes"][name] = report["notes"][name]
            with self.assertRaisesRegex(GateError, "notes"):
                self.sign(prefilled, report)
        self.assertFalse((self.root / "out.json").exists())

    def test_both_product_profiles_need_an_exact_clean_history_review(self):
        for shard in PRODUCTS:
            for group in ("added", "missing", "changed"):
                for value in (None, dict(count=1, ids=[]), dict(count=False, ids=[]), dict(count=0, ids=["extra"])):
                    plan, report = self.contract()
                    changes = report["notes"][shard]["history_changes"]
                    if value is None:
                        del changes[group]
                    else:
                        changes[group] = value
                    with self.subTest(shard=shard, group=group, value=value):
                        with self.assertRaisesRegex(GateError, "notes"):
                            self.sign(plan, report)
                        plan["notes"][shard]["history_changes"] = changes
                        with self.assertRaisesRegex(GateError, "historical review"):
                            self.sign(plan, report)
        self.assertFalse((self.root / "out.json").exists())

    def test_signer_checks_run_obligations_even_when_report_and_plan_agree(self):
        for case, owner in (("rust:lib:lib:lib#omitted", "run"), ("sdk:missing#case", "run"),
                            ("rust:lib:lib:lib#test", "manual"), ("sdk:client:lib:client#test", "covered by parent")):
            plan, report = self.contract()
            plan["ignores"][case] = report["ignores"][case] = owner
            with self.subTest(case=case), self.assertRaisesRegex(GateError, "native plan"):
                self.sign(plan, report)
            self.assertFalse((self.root / "out.json").exists())
        plan, report = self.contract()
        for case in ("rust:lib:lib:lib#test", "sdk:client:lib:client#test"):
            plan["ignores"][case] = report["ignores"][case] = "run"
        self.assertTrue(self.sign(plan, report)["ok"])

    def test_full_denies_partial_or_replaced_shard_results(self):
        plan, report = self.contract()
        for index, row in enumerate(report["shards"]):
            cases = row["cases"]
            first = next(iter(cases))
            rest = {k: v for k, v in cases.items() if k != first}
            for change in (dict(exit_code=1), dict(exit_code=False), dict(executed=True), dict(expected=0),
                           dict(events=False), dict(events=1.0), dict(extra_events=True), dict(extra_events=1),
                           dict(shard="unknown"), dict(cases=rest | {"substitute": "passed"}),
                           dict(cases=rest | {first: "skipped"}), dict(cases=rest | {first: "failed"}),
                           dict(cases=rest | {first: "cancelled"}), dict(cases=rest | {first: True})):
                changed = deepcopy(report)
                changed["shards"][index].update(change)
                with self.subTest(shard=row["shard"], change=change), self.assertRaisesRegex(GateError, "full:"):
                    self.sign(plan, changed)
            for replacement in ([], [report["shards"][index - 1]]):
                changed = deepcopy(report)
                changed["shards"][index:index+1] = replacement
                with self.subTest(index=index, missing=not replacement), self.assertRaisesRegex(GateError, "full:"):
                    self.sign(plan, changed)
        self.assertFalse((self.root / "out.json").exists())

    def test_full_denies_diagnostic_runs_and_unverified_metadata(self):
        plan, report = self.contract()
        a, b = report["audits"]
        for change in (dict(scope="local"), dict(scope="diagnostic"), dict(reproduced_pass=True),
                       dict(binary_sha256=None), dict(first_failure={}), dict(errors=[{}]), dict(executed=1),
                       dict(audits=[a]), dict(audits=[a, a]), dict(audits=[a, dict(b, exit_code=False)]),
                       dict(audits=[a, dict(b, executed=1)]), dict(audits=[a, dict(b, exit_code=1)]),
                       dict(shards=[]), dict(exclusions={}), dict(ignores={}), dict(discovery={}), dict(notes={})):
            with self.subTest(change=change), self.assertRaisesRegex(GateError, "full:"):
                self.sign(plan, report | change)
        for shard in PRODUCTS:
            for key, value in (("audit_exit", False), ("export_exit", 1), ("exit_code", 2), ("open_extensions", 1),
                               ("history_drift_count", 1), ("plan_sha256", "a" * 64), ("reference_only", True)):
                changed = deepcopy(report)
                changed["notes"][shard][key] = value
                with self.subTest(product=shard, field=key), self.assertRaisesRegex(GateError, "full:"):
                    self.sign(plan, changed)
            unresolved, changed = deepcopy(plan), deepcopy(report)
            for record in (unresolved, changed):
                record["notes"][shard]["pending"] = ["unimplemented"]
            with self.assertRaisesRegex(GateError, "obligations"):
                self.sign(unresolved, changed)
        for shard in plan["cases"]:
            changed = deepcopy(plan)
            del changed["cases"][shard]
            with self.subTest(missing=shard), self.assertRaisesRegex(GateError, "plan families"):
                self.sign(changed, report)
        self.assertFalse((self.root / "out.json").exists())

    def test_script_discovery_expands_scenarios_and_interop_without_report(self):
        source = dict(units={"python:test.py": ["Test.case"], "node:test.mjs": ["case"]},
                      summary=dict(unit_cases=2, scenario_cases=5), interop={"live": ["client", "server"]},
                      groups=dict(scenarios={"tests/e2e_node_compat.mjs": [{"id": "live"}],
                                             "test.py": [{"id": "default"}, {"id": "matrix", "case_ids": ["a", "b"]}]}))
        plan = script_cases(source)
        self.assertEqual(plan["scenario:test.py:matrix"], ["scenario:test.py:matrix#a", "scenario:test.py:matrix#b"])
        self.assertEqual(len(plan["scenario:tests/e2e_node_compat.mjs:live"]), 2)
        self.assertEqual(plan["scenario:test.py:default"], ["scenario:test.py:default#default"])
        source["groups"]["scenarios"]["test.py"].pop()
        with self.assertRaisesRegex(GateError, "incomplete script"):
            script_cases(source)

    def test_unverified_full_cannot_issue_receipt(self):
        raw, out = self.root / "raw.json", self.root / "out.json"
        for arch in ARCHES:
            original = read_record(self.base / f"raw-{arch}-full.json")
            compact = read_record(self.inputs / f"checks-{arch}-full/evidence.json")
            for report in (original, dict(original, total=1, passed=1), compact):
                raw.write_text(json.dumps(report))
                with self.subTest(arch=arch, fields=report.keys()), self.assertRaisesRegex(GateError, "independent plan"):
                    check_report_file(self.inputs / f"package-{arch}", arch, self.batch, "full", raw, out, self.pins)
                self.assertFalse(out.exists())

    def test_compact_ledger_at_both_boundaries(self):
        for arch in ARCHES:
            path = self.inputs / f"checks-{arch}-full/evidence.json"
            original = read_record(path)
            (a, first), (b, second), *_ = original.pop("passed_by_shard").items()
            for ledger, total in ((None, 2), ({}, 2), ({a: first}, 1), ({a: first}, 2),
                                  ({a: [], b: second}, 2), ({a: first, b: first}, 2),
                                  ({a: first * 2}, 2), ({a: first, b: ["bad"]}, 2),
                                  ({"other": first, b: second}, 2)):
                changed = dict(original, passed=total, total=total)
                if ledger is not None:
                    changed["passed_by_shard"] = ledger
                path.write_text(json.dumps(changed))
                pins = producer_needs(self.inputs)
                for publish, needs in ((False, pins), (True, self.publisher("f" * 64) | pins)):
                    with self.subTest(arch=arch, publish=publish, ledger=ledger), self.assertRaisesRegex(GateError, "full:"):
                        admit(self.root, self.batch, needs, publish=publish)
                    self.assertFalse((self.root / "dist").exists())
            shutil.copyfile(self.fixture / path.parent.name / path.name, path)

    def test_both_architectures_must_match_the_checked_out_test_ids(self):
        def sha(text):
            return hashlib.sha256(text.encode()).hexdigest()

        name = "test.py"
        test = self.root / name
        test.write_text(test.read_text() + "class Checks:\n    if PROCESS_CHECKS:\n        def test_accounting(self): pass\n")
        inventory = deepcopy(self.inventory)
        inventory["groups"]["python"][name] = [2, sha(json.dumps(["Checks.test_accounting", "Demo.test_unit"]))]
        (self.root / INVENTORY).write_text(canonical(inventory))
        records = {key: read_record(self.fixture / key / ("build.json" if key.startswith("package-") else "evidence.json"))
                   for key in ARTIFACTS}
        shard = "python:" + name
        for arch in ARCHES:
            key = f"checks-{arch}-full"
            record = records[key]
            record["inventory_sha256"] = sha(json.dumps(inventory, sort_keys=True))
            record["total"] += 1
            record["passed"] += 1
        for method in ("Checks.test_replacement", "Checks.test_accounting"):
            for arch in ARCHES:
                key = f"checks-{arch}-full"
                records[key]["passed_by_shard"][sha(shard)] = sorted(
                    [sha(shard + "#Demo.test_unit"), sha(shard + "#" + method)])
                (self.inputs / key / "evidence.json").write_text(canonical(records[key]))
            pins = producer_needs(self.inputs)
            digest = sha(canonical(records))
            if method == "Checks.test_accounting":
                self.assertEqual(admit(self.root, self.batch, pins, publish=False), digest)
                continue
            for publish, needs in ((False, pins), (True, self.publisher(digest) | pins)):
                with self.assertRaisesRegex(GateError, "unit cases differ from checkout"):
                    admit(self.root, self.batch, needs, publish=publish)
            self.assertFalse((self.root / "dist").exists())

    def test_downloads_bind_required_native_ids_even_when_both_ledgers_match(self):
        inventory = deepcopy(self.inventory)
        inventory["ignored"]["tests.rs#required"] = "offline fixture"
        inventory["owners"]["tests.rs#required"] = ["rust:lib:lib:lib#tests::required", "run"]
        (self.root / INVENTORY).write_text(canonical(inventory))
        original = {key: read_record(self.fixture / key / ("build.json" if key.startswith("package-") else "evidence.json"))
                    for key in ARTIFACTS}
        rust, sdk = fingerprint("rust:lib:lib:lib"), fingerprint("sdk:client:lib:client")
        case = fingerprint("rust:lib:lib:lib#tests::required")
        for change in ("omit", "replace", "misplace", "family", "manual", "valid"):
            records = deepcopy(original)
            for arch in ARCHES:
                key = f"checks-{arch}-full"
                data = records[key]
                data["inventory_sha256"] = inventory_digest(inventory)
                ledger = data["passed_by_shard"]
                if change != "omit":
                    shard = sdk if change == "misplace" else rust
                    entry = fingerprint("rust:lib:lib:lib#other") if change == "replace" else case
                    ledger[shard] = sorted([*ledger[shard], entry])
                if change == "family":
                    data["native_shards"] = {"rust": [sdk], "sdk": [rust]}
                if change == "manual":
                    ledger[sdk] = sorted([*ledger[sdk], fingerprint("rust:lib:lib:lib#driver")])
                data["total"] = data["passed"] = sum(map(len, ledger.values()))
                (self.inputs / key / "evidence.json").write_text(canonical(data))
            pins = producer_needs(self.inputs)
            digest = fingerprint(canonical(records))
            if change == "valid":
                self.assertEqual(admit(self.root, self.batch, pins, publish=False), digest)
                continue
            for publish, needs in ((False, pins), (True, self.publisher(digest) | pins)):
                reason = "native targets" if change == "family" else "native case"
                with self.subTest(change=change, publish=publish), self.assertRaisesRegex(GateError, reason):
                    admit(self.root, self.batch, needs, publish=publish)
            self.assertFalse((self.root / "dist").exists())

    def test_downloads_require_the_same_portable_cases_even_with_matching_pins(self):
        def sha(name):
            return hashlib.sha256(name.encode()).hexdigest()

        original = {key: read_record(self.fixture / key / ("build.json" if key.startswith("package-") else "evidence.json"))
                    for key in ARTIFACTS}
        cells = [f"checks-{arch}-full" for arch in ARCHES]
        python, node = sha("python:test.py"), sha("node:test.mjs")
        scenario = sha("scenario:driver.py:default")
        for selected in (cells[:1], cells[1:], cells):
            for change in ("swap", "current", "legacy", "missing", "count", "scenario", "unplanned",
                           "relabel", "repeat", "index", "missing index", "no sdk", "inventory", "missing digest"):
                records = deepcopy(original)
                for key in selected:
                    data = records[key]
                    ledger, native = data["passed_by_shard"], data["native_shards"]
                    if change == "swap":
                        ledger[python], ledger[node] = ledger[node], ledger[python]
                    elif change in ("current", "legacy"):
                        ledger[sha(PRODUCTS[change == "legacy"])] = [sha("substitute")]
                    elif change == "missing":
                        ledger[sha("substitute")] = ledger.pop(node)
                    elif change == "count":
                        ledger[python] = sorted([*ledger[python], sha("extra")])
                        data["passed"] += 1
                        data["total"] += 1
                    elif change == "scenario":
                        ledger[scenario] = [sha("different variant")]
                    elif change == "unplanned":
                        ledger[sha("unexpected")] = ledger.pop(sha("sdk:client:lib:client"))
                    elif change == "relabel":
                        native["rust"] = sorted([*native["rust"], python])
                    elif change == "repeat":
                        native["sdk"] = native["rust"]
                    elif change == "index":
                        native["rust"] = [False]
                    elif change == "missing index":
                        del data["native_shards"]
                    elif change == "no sdk":
                        del native["sdk"]
                    elif change == "inventory":
                        data["inventory_sha256"] = sha("other checkout")
                    else:
                        del data["inventory_sha256"]
                for key in cells:
                    (self.inputs / key / "evidence.json").write_text(canonical(records[key]))
                pins = producer_needs(self.inputs)
                digest = sha(canonical(records))
                for publish, needs in ((False, pins), (True, self.publisher(digest) | pins)):
                    with self.subTest(cells=selected, change=change, publish=publish), self.assertRaisesRegex(GateError, "full:"):
                        admit(self.root, self.batch, needs, publish=publish)
                self.assertFalse((self.root / "dist").exists())
