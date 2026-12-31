"""Freeze C's unfiltered discovery before running full and reconcile its JSON afterwards."""
from __future__ import annotations

import ast
import hashlib
import importlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
from types import SimpleNamespace
from typing import NamedTuple
from urllib.parse import quote

from evidence import ARCHES, ROOT, GateError, canonical, checkout_files, fingerprint, full_ledger, read_record, require, unique
from failure import discovery_failure

FULL = Path("scripts/qualification/full")
CATALOG = Path("scripts/product_cases/catalog")
PRODUCT_TAGS = {"0.21.0": "v021", "0.18.2": "v0182"}
PRODUCTS = tuple("product:" + version for version in PRODUCT_TAGS)
FAMILIES = {"python", "node", "scenario", "product", "rust", "sdk"}
NATIVE = ("rust", "sdk")
INTEROP_ENTRY = "tests/e2e_node_compat.mjs"
CLI_GOLDEN = "tests/fixtures/node_compat/cli-golden.json"
INTEROP_INPUTS = {INTEROP_ENTRY, CLI_GOLDEN, "tests/node_compat/integration.mjs",
                  "tests/node_compat/daemon.mjs", "tests/node_compat/relay.mjs"}
INTEROP_ARGS = {"default": [], "differential": ["--oracle", "--rust-cli", "{cli}"],
                "daemon": ["--daemon-smoke", "{daemon}"]}


# ARM64 runs the package rejection test, never the historical load itself.
MANUAL_SHARD = "rust:paseo-daemon:test:release_load_diag"
MANUAL_CASE = "release_profile_records_rpc_stream_queue_and_disconnect_rss_evidence"
MANUAL_OWNER = "manual historical load diagnostic"
LOAD_GUARD = "release_diagnostic_rejects_unpinned_package_before_startup"


def cargo_targets(root: Path, kind: str, data: dict, files: set[str]) -> list[str]:
    """Read workspace targets independently of full's native registration."""
    sdk = root / "sdk/rust"
    workspace = root if kind == "rust" else sdk

    def tracked(path: Path) -> bool:
        # Cargo auto-discovers even ignored tests. The independent SDK is
        # nested under the root, so a root prefix alone cannot prove ownership.
        return (path.is_relative_to(workspace) and path.is_relative_to(sdk) == (kind == "sdk")
                and str(path.relative_to(root)) in files and path.resolve() == path and path.is_file())

    members, packages = data.get("workspace_members"), data.get("packages")
    require(kind in NATIVE and tracked(workspace / "Cargo.toml") and data.get("workspace_root") == str(workspace)
            and type(data.get("version")) is int
            and data["version"] == 1 and isinstance(members, list) and members and isinstance(packages, list)
            and len(set(members)) == len(members) == len(packages), "full: invalid Cargo workspace")
    pending = set(members)
    names = []
    for package in packages:
        require(package["id"] in pending and package["targets"] and isinstance(package["targets"], list),
                "full: invalid Cargo package")
        pending.remove(package["id"])
        manifest = Path(package["manifest_path"])
        require(manifest.name == "Cargo.toml" and tracked(manifest), "full: foreign Cargo manifest")
        for target in package["targets"]:
            source = Path(target["src_path"])
            require(tracked(source), "full: foreign Cargo target")
            require(isinstance(target["kind"], list) and len(target["kind"]) == 1
                    and target["kind"][0] in ("lib", "bin", "test", "example", "bench")
                    and type(target["doctest"]) is bool and all(isinstance(v, str) and re.fullmatch(r"[\w.-]+", v)
                        for v in (package["name"], target["name"])), "full: invalid Cargo target")
            names.append(f"{kind}:{package['name']}:{target['kind'][0]}:{target['name']}")
            if target["doctest"]:
                names.append(f"{kind}:doc:{target['name']}")
    require(len(names) == len(set(names)) and any(s.startswith(kind + ":doc:") for s in names),
            "full: duplicate Cargo target or missing doctest workspace")
    return names


def target_pins(root: Path, metadata: Path) -> dict[str, str]:
    """Sign target identities only, never Cargo paths or build logs."""
    from evidence import exact_dir
    exact_dir(metadata, {"rust.json", "sdk.json"})
    files = checkout_files(root)
    pins = {}
    for kind in NATIVE:
        names = cargo_targets(root, kind, read_record(metadata / f"{kind}.json"), files)
        pins[kind] = fingerprint(canonical(sorted(map(fingerprint, names))))
    return pins


def check_target_pins(pins) -> None:
    require(isinstance(pins, dict) and pins.keys() == set(NATIVE) and all(
            isinstance(v, str) and re.fullmatch(r"[a-f0-9]{64}", v) for v in pins.values())
            and len(set(pins.values())) == len(NATIVE), "full: missing or invalid build target pins")


def manual_listing(arch: str) -> dict:
    require(arch in ARCHES, "full: unknown historical load architecture")
    arm = arch == "aarch64"
    return dict(manual=[MANUAL_CASE], listed=[LOAD_GUARD, MANUAL_CASE] if arm else [],
                ignored=[MANUAL_CASE] if arm else [], list_exit=0, ignore_list_exit=0)


def check_target_index(native, empty, owners, pins, arch, guard_ids) -> bool:
    check_target_pins(pins)
    require(isinstance(empty, dict) and empty.keys() == set(NATIVE) and isinstance(native, dict)
            and native.keys() == set(NATIVE), "full: incomplete native target index")
    manual = {case: owner for case, owner in owners.items()
              if owner == MANUAL_OWNER or case.partition("#")[0] == MANUAL_SHARD}
    require(not manual or manual == {MANUAL_SHARD + "#" + MANUAL_CASE: MANUAL_OWNER},
            "full: wrong historical load driver")
    driver = fingerprint(MANUAL_SHARD)
    guard = bool(manual) and arch == "aarch64"
    require(guard_ids == ([fingerprint(MANUAL_SHARD + "#" + LOAD_GUARD)] if guard else None),
            "full: wrong historical load guard cases")
    seen = set()
    for kind in NATIVE:
        for group, needs_driver in ((native[kind], guard and kind == "rust"), (empty[kind], False)):
            require(isinstance(group, list) and all(isinstance(k, str) and re.fullmatch(r"[a-f0-9]{64}", k) for k in group)
                    and group == sorted(set(group)), "full: invalid native target index")
            require((driver in group) == needs_driver, "full: incorrect historical load target")
            require(seen.isdisjoint(group), "full: invalid native target index")
            seen.update(group)
        targets = native[kind] + empty[kind]
        if kind == "rust" and manual and not guard:
            # The x86_64 binary has no tests. C only records its two listings.
            targets.append(driver)
        require(native[kind] and pins[kind] == fingerprint(canonical(sorted(targets))),
                "full: native targets differ from build metadata")
    return bool(manual)


def native_index(plan: dict, pins: dict) -> dict:
    def classify(names):
        return {kind: sorted(fingerprint(s) for s in names if s.startswith(kind + ":")) for kind in NATIVE}

    native, empty = classify(plan["cases"]), classify(plan["audits"])
    arch = os.uname().machine
    ids = plan["cases"].get(MANUAL_SHARD)
    manual = check_target_index(native, empty, plan["ignores"], pins, arch,
                                [fingerprint(key) for key in ids] if ids is not None else None)
    require(set(plan["notes"]) == set(PRODUCTS) | ({MANUAL_SHARD} if manual else set()),
            "full: unexpected or missing native notes")
    index = dict(native_shards=native, empty_targets=empty)
    if manual:
        listing = canonical(plan["notes"][MANUAL_SHARD])
        require(listing == canonical(manual_listing(arch)), "full: invalid historical load listing")
        index["manual_listing_sha256"] = fingerprint(listing)
    return index


def script_cases(discovery: dict) -> dict:
    """Derive names from source declarations, independently of the runner's job queue."""
    cases = dict(discovery["units"])
    for path, variants in discovery["groups"]["scenarios"].items():
        for variant in variants:
            name = variant["id"]
            shard = f"scenario:{path}:{name}"
            require(shard not in cases, "full: duplicate scenario")
            cases[shard] = (discovery["interop"][name] if path == INTEROP_ENTRY
                            else variant.get("case_ids", [name]))
    for scenario, key in ((False, "unit_cases"), (True, "scenario_cases")):
        size = sum(len(ids) for shard, ids in cases.items() if shard.startswith("scenario:") == scenario)
        require(size == discovery["summary"][key] > 0, "full: incomplete script discovery")
    return {shard: [shard + "#" + name for name in ids] for shard, ids in cases.items()}


def export_category(message: bytes) -> str:
    # The exporter can include arbitrary paths or upstream text. Emit only
    # reviewed categories, even for an unknown or truncated failure.
    if not message.startswith(b"catalog export failed, "):
        return "process"
    detail = message.removeprefix(b"catalog export failed, ")
    if detail.startswith(b"io_"):
        tag = detail.removesuffix(b"\n")
        if re.fullmatch(rb"io_(snapshot|package|registration|launch|cleanup|history|output|catalog)_"
                        rb"(missing|denied|not_empty|files|space|memory|busy|pipe|size|length|executable_busy|device|other)", tag):
            return tag.decode("ascii")
        return "io"
    if detail.startswith((b"upstream version or source drift", b"incomplete package pin set",
                          b"missing Node or upstream tree", b"unexpected nested current CLI")):
        return "upstream_inputs"
    if b"registration export failed" in detail:
        return "node_registration"
    if detail.startswith((b"CLI registration drift", b"new parser conventions")):
        return "registration"
    if detail.startswith((b"stale source snapshot", b"unreviewed", b"case or behavior snapshot drift")):
        return "snapshot"
    if b"timed out after" in detail:
        return "child_timeout"
    if detail.startswith(b"[Errno "):
        return "io"
    return "catalog"


def export(root: Path, path: Path, *args):
    # The two public locks were installed by the workflow. Do not inherit
    # provider settings, Actions command files, or a developer's oracle path.
    profile = ("extensions" if path.name == "extension_plan.py" else
               "0.18.2" if "--legacy" in args else "0.21.0")
    error = f"full: independent export failed profile={profile}"
    with tempfile.TemporaryDirectory() as home, tempfile.TemporaryFile() as diagnostics:
        try:
            result = subprocess.run([sys.executable, "-B", path, *args], cwd=root, timeout=600,
                                    env={"PATH": os.environ["PATH"], "HOME": home, "TMPDIR": home,
                                         "PRODUCT_CASES_ORACLE": "npm", "LANG": "C.UTF-8"},
                                    stdout=subprocess.PIPE, stderr=diagnostics)
        except subprocess.TimeoutExpired:
            raise GateError(f"{error} reason=timeout") from None
        except OSError:
            raise GateError(f"{error} reason=launch") from None
        if result.returncode:
            diagnostics.seek(0)
            reason = export_category(diagnostics.read(4096))
            raise GateError(f"{error} exit={result.returncode} reason={reason}")
    return json.loads(result.stdout, object_pairs_hook=unique)


class HistoryDeclaration(NamedTuple):
    owner: str
    domain: str
    anchor: str
    steps: dict[str, str]


def history_declarations(history: dict, version: str) -> dict[str, HistoryDeclaration]:
    """Rebuild B's per-step reservations from the checked-out historical declarations."""
    versions = list(PRODUCT_TAGS)
    rows, pins = history.get("regressions"), history.get("sources_sha256")
    require(history.get("versions") == versions and version in versions and isinstance(rows, list)
            and isinstance(pins, dict) and pins, "full: incomplete historical profiles")
    prefix = "" if version == versions[0] else "legacy:"
    expected, owners = {}, set()
    for row in rows:
        require(isinstance(row, list) and len(row) >= 4 and all(isinstance(s, str) and s for s in row),
                "full: invalid historical declaration")
        name, domain, command, *steps = row
        match = re.fullmatch(r"([0-9]{8}-[a-f0-9]{6})(?:-[a-z-]+)?", name)
        require(match, "full: invalid historical identifier")
        source = f"bug-{name}.md"
        owner = f"{prefix}history:bug-{match[1]}"
        require(owner not in owners, "full: duplicate historical source")
        owners.add(owner)
        require(len(set(steps)) == len(steps) and all(re.fullmatch("[a-z0-9-]+", s) for s in steps),
                "full: invalid historical steps")
        ids = {f"replay:{step}": f"rp13b.{domain}.history.bug-{match[1]}.{step}.{PRODUCT_TAGS[version]}.r1"
               for step in steps}
        expected[source] = HistoryDeclaration(owner, domain, f"{prefix}cli:{command}", ids)
    require(expected.keys() == pins.keys(), "full: historical declarations differ from pinned sources")
    return expected


def check_history_export(history: dict, data: dict, version: str) -> None:
    """Related cases cannot discharge a reserved step, even under the same behavior."""
    expected = history_declarations(history, version)
    domains = {item["behavior_id"]: item["domain"] for item in data["behaviors"]}
    for item in data["behaviors"]:
        key = item["behavior_id"]
        if not key.removeprefix("legacy:").startswith("history:"):
            continue
        declaration = expected.pop(item.get("source"), None)
        require(declaration and declaration.owner == key and declaration.domain == item["domain"]
                and declaration.anchor == item.get("anchor"),
                "full: historical behavior differs from declaration")
        require(domains.get(item["anchor"]) == item["domain"], "full: unresolved historical CLI anchor")
        executed = {case["case_id"] for case in item["cases"]}
        remaining = {gap: case for gap, case in declaration.steps.items() if case not in executed}
        require(item["pending_case_ids"] == remaining, "full: missing or misassigned historical step")
    require(not expected, f"full: missing historical behaviors={len(expected)}")


def check_product_export(history: dict, data: dict, version: str) -> None:
    check_history_export(history, data, version)
    owners = {item["behavior_id"] for item in data["behaviors"]}
    suffix = f".{PRODUCT_TAGS[version]}.r1"
    for item in data["behaviors"]:
        owner, pending = item["behavior_id"], item["pending_case_ids"]
        prefix = f"rp13b.{item['domain']}."
        require(item["cases"] or pending, "full: empty product behavior")
        name = owner.removeprefix("legacy:")
        if not name.startswith("history:"):
            stem = prefix + "pending." + quote(name, safe="") + "@"
            require(all(gap and case == stem + quote(gap, safe="") + suffix for gap, case in pending.items()),
                    "full: unbound product obligation")
        require(all(case.get("gap") in pending for case in item["reference_only"]),
                "full: unbound reference-only case")
        for case in (*item["cases"], *item["reference_only"]):
            key, links = case["case_id"], case["related"]
            require(key.startswith(prefix) and key.endswith(suffix), "full: wrong case domain or version")
            require(isinstance(links, list) and len(set(links)) == len(links) and owner not in links
                    and all(link in owners for link in links), "full: invalid related behavior")


def clean_history() -> dict:
    return dict(history_drift_count=0, history_drift=[],
                history_changes={kind: {"count": 0, "ids": []} for kind in ("added", "missing", "changed")})


def product_cases(root: Path, product) -> tuple[dict, dict]:
    cases, notes = {}, {}
    history = read_record(root / CATALOG / "history.json")
    for shard in PRODUCTS:
        current = shard == PRODUCTS[0]
        flags = [] if current else ["--legacy"]
        data = export(root, CATALOG / "export_plan.py", "--all", *flags)
        version = shard.removeprefix("product:")
        bindings, pending = product.index(SimpleNamespace(root=root), version, data)
        check_product_export(history, data, version)
        note = dict(**clean_history(), export_exit=0, exit_code=0, audit_exit=0,
                    plan_sha256=data["plan_sha256"], pending=pending, reference_only=data["reference_count"],
                    open_extensions=0)
        names = [case["case_id"] for case in bindings]
        if current:
            extra = export(root, FULL / "extension_plan.py")
            require(isinstance(extra, list) and extra, "full: empty extension plan")
            note["extensions"] = len(extra)
            names.extend(extra)
        print(f"full: {shard} cases={len(bindings)} extensions={note.get('extensions', 0)} "
              f"pending={len(pending)} reference_only={data['reference_count']}", flush=True)
        cases[shard] = [shard + "#" + name for name in names]
        notes[shard] = note
    return cases, notes


def native_cases(sha: str, discovery: dict, runtime, rust, ledger) -> None:
    # Only test listings and metadata, including zero-case targets. Never call
    # fixtures(), binaries(), Ledger.execute() or a release build here.
    with runtime.checkout(sha) as tree:
        tree.relocate({p for p in discovery["files"] if "/tests/" in p and p.endswith(".rs")})
        for sdk in (False, True):
            rust.register_rust(tree, ledger, discovery["owners"], sdk=sdk)
    require(not ledger.errors and ledger.plan.keys() == ledger.jobs.keys(), "full: incomplete native discovery")


def native_audits(ledger) -> tuple[list[str], bool]:
    """Bind the terminal format to discovery, never to fields supplied by the report."""
    jobs = ledger.audits
    require(isinstance(jobs, dict) and all(callable(job) for job in jobs.values()),
            "full: missing native audit job")
    if not hasattr(ledger, "audit_plan") and not hasattr(ledger, "planned_counts"):
        # The public runner registers audits in one table and only emits
        # counts in checkpoints. Cargo target coverage is required either way.
        return sorted(jobs), False
    planned = getattr(ledger, "audit_plan", None)
    require(isinstance(planned, dict) and planned is not jobs and planned.keys() == jobs.keys()
            and callable(getattr(ledger, "planned_counts", None)), "full: incomplete native audit registration")
    return sorted(planned), True


def native_owners(inventory: dict) -> dict[str, str]:
    """Map C's reviewed ignore declarations to their unique libtest IDs."""
    ignored, entries = inventory.get("ignored"), inventory.get("owners")
    require(isinstance(ignored, dict) and ignored and isinstance(entries, dict) and entries.keys() == ignored.keys(),
            "full: missing native ignore ownership")
    owners = {}
    for source, entry in entries.items():
        require(isinstance(entry, list) and len(entry) == 2
                and all(isinstance(v, str) and v and v == v.strip() for v in entry),
                "full: malformed native ignore ownership")
        case, owner = entry
        shard, sep, name = case.partition("#")
        require(shard.partition(":")[0] in NATIVE and sep and name and "#" not in name and case not in owners
                and source.endswith(".rs#" + name.split("::")[-1]), "full: invalid or duplicate native ignore ID")
        owners[case] = owner
    return owners


def freeze(sha: str) -> dict:
    # Import only on the read-only native full runner. The other two legs
    # and both publication boundaries must work without executing C's code.
    old_path = sys.path.copy()
    modules = {}
    try:
        sys.path.insert(0, str(ROOT / FULL))
        for name in ("discover", "runtime", "product", "rust", "ledger"):
            module = importlib.import_module(name)
            require(Path(module.__file__).resolve() == ROOT / FULL / f"{name}.py", "full: wrong discovery module")
            modules[name] = module
        discovery = modules["discover"].discover(ROOT)
        inventory = read_record(ROOT / FULL / "inventory.json")
        require(discovery["summary"]["inventory_sha256"] == inventory_digest(inventory)
                and discovery["owners"] == native_owners(inventory), "full: discovery differs from reviewed inventory")
        require(discovery["units"] == unit_cases(ROOT, inventory, checkout_files(ROOT)),
                "full: discovered units differ from checkout")
        require(discovery["interop"] == interop_cases(ROOT, inventory), "full: interop discovery differs from checkout")
        cases = script_cases(discovery)
        products, notes = product_cases(ROOT, modules["product"])
        ledger = modules["ledger"].Ledger()
        native_cases(sha, discovery, modules["runtime"], modules["rust"], ledger)
        audits, reports_plan_counts = native_audits(ledger)
        cases.update(products)
        cases.update(ledger.plan)
        plan = dict(cases=cases, audits=audits, reports_plan_counts=reports_plan_counts, notes=notes | ledger.notes,
                    discovery=discovery["summary"], exclusions=discovery["groups"]["manual"], ignores=discovery["owners"])
        check_plan(plan)
        print(f"full: planned {len(cases)} shards, {sum(map(len, cases.values()))} cases, {len(audits)} audits")
        return plan
    except GateError:
        raise
    except Exception as error:
        # Diagnostics are bounded even when a loader fails on a private path.
        raise GateError(discovery_failure(error, modules.get("runtime"))) from None
    finally:
        sys.path[:] = old_path


def check_plan(plan: dict) -> None:
    fields = {"cases", "discovery", "exclusions", "ignores", "notes", "audits", "reports_plan_counts"}
    require(isinstance(plan, dict) and set(plan) == fields and type(plan["reports_plan_counts"]) is bool,
            "full: missing independent plan")
    cases, audits, notes = plan["cases"], plan["audits"], plan["notes"]
    require(isinstance(cases, dict) and {s.partition(":")[0] for s in cases} == FAMILIES
            and {s for s in cases if s.startswith("product:")} == set(PRODUCTS), "full: incomplete plan families")
    for shard, ids in cases.items():
        require(isinstance(ids, (tuple, list)) and ids and all(isinstance(i, str) and i.startswith(shard + "#")
                and i[len(shard)+1:].strip() for i in ids) and len(set(ids)) == len(ids), "full: invalid plan IDs")
    require(isinstance(audits, list) and audits and all(isinstance(s, str) and s.startswith(("rust:", "sdk:"))
            for s in audits) and len(set(audits)) == len(audits) and not cases.keys() & set(audits),
            "full: invalid audit plan")
    require(isinstance(notes, dict) and all(isinstance(notes.get(s), dict) for s in PRODUCTS),
            "full: missing product discovery")
    # An ignored test assigned to 'run' must be in the plan even if both
    # native listings and the eventual result omit it in exactly the same way.
    owners = plan["ignores"]
    require(isinstance(owners, dict) and owners, "full: missing native ignore ownership")
    for case, owner in owners.items():
        shard = case.partition("#")[0]
        require((case in cases.get(shard, ())) == (owner == "run"), "full: native plan differs from ignore ownership")


def reconcile_report(report: dict, plan: dict | None, binary: str) -> dict:
    check_plan(plan)
    # full/run.py writes progress to the same path as the terminal result.
    require(report.get("complete") is True and not {"stage", "active"} & report.keys(),
            "full: expected a completed report without checkpoint fields")
    for key, size in (("planned_shards", len(plan["cases"])), ("planned_audits", len(plan["audits"]))):
        if plan["reports_plan_counts"]:
            require(type(report.get(key)) is int and report[key] == size, f"full: missing or incorrect {key}")
        else:
            require(key not in report, f"full: unexpected checkpoint field {key}")
    require(report.get("scope") == "ci" and report.get("binary_sha256") == binary
            and report.get("errors") == [] and "first_failure" in report and report["first_failure"] is None
            and "reproduced_pass" not in report, "full: failed, diagnostic or unbound result")
    require(type(report.get("executed")) is int and report["executed"] == report["total"],
            "full: invalid executed total")
    for shard in PRODUCTS:
        require(plan["notes"][shard].get("pending") == [], "full: unresolved product obligations")
        expected_history = clean_history()
        require(canonical({k: plan["notes"][shard].get(k) for k in expected_history}) == canonical(expected_history),
                "full: incomplete historical review")
    # JSON equality must distinguish booleans, integers and floats, even in
    # the nested catalog exit codes, reference counts and discovery totals.
    for key in ("discovery", "exclusions", "ignores"):
        require(isinstance(plan[key], dict) and plan[key] and canonical(report.get(key)) == canonical(plan[key]),
                f"full: inconsistent {key}")
    # register_docs emits these only when Cargo executes the doctest targets.
    # Listing those targets before the run cannot establish their exit status.
    exits = {kind + ":doc": {"cargo_exit_code": 0} for kind in NATIVE}
    require(not exits.keys() & plan["notes"].keys()
            and canonical(report.get("notes")) == canonical(plan["notes"] | exits), "full: inconsistent notes")
    audits = report.get("audits")
    expected = [dict(shard=s, exit_code=0, executed=0) for s in plan["audits"]]
    require(isinstance(audits, list) and sorted(map(canonical, audits)) == sorted(map(canonical, expected)),
            "full: incomplete or failed empty-target audits")
    rows = report.get("shards")
    require(isinstance(rows, list) and rows, "full: missing shards")
    runs = []
    for row in rows:
        require(isinstance(row, dict) and set(row) == {"shard", "expected", "executed", "events", "extra_events",
                "exit_code", "cases"} and isinstance(row["cases"], dict), "full: malformed shard")
        size = len(row["cases"])
        require(all(type(row[k]) is int and row[k] == n for k, n in
                    (("expected", size), ("events", size), ("extra_events", 0))), "full: inconsistent shard events")
        runs.append(SimpleNamespace(shard=row["shard"], exit_code=row["exit_code"], executed=row["executed"],
                                    outcomes=row["cases"].items()))
    return full_ledger(plan["cases"], runs, report["total"])


def compact_report(report: dict, plan: dict | None, binary: str, pins: dict | None) -> dict:
    ledger = reconcile_report(report, plan, binary)
    inventory = plan["discovery"].get("inventory_sha256")
    require(isinstance(inventory, str) and re.fullmatch("[a-f0-9]{64}", inventory), "full: missing inventory digest")
    return dict(passed_by_shard=ledger, inventory_sha256=inventory, **native_index(plan, pins))


def inventory_digest(value) -> str:
    # Match discover.signature's sorted JSON encoding, including its whitespace.
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def python_declarations(source: Path, name: str) -> list[str]:
    """Collect unittest names without importing the module in publish."""
    tree = ast.parse(source.read_bytes(), filename=name)
    functions = (ast.FunctionDef, ast.AsyncFunctionDef)
    ids = [fn.name for fn in tree.body if isinstance(fn, functions) and fn.name.startswith("test_")]
    for cls in tree.body:
        if not isinstance(cls, ast.ClassDef):
            continue
        for member in cls.body:
            # The release driver requires PROCESS_CHECKS on both runners.
            guarded = (isinstance(member, ast.If) and isinstance(member.test, ast.Name)
                       and member.test.id == "PROCESS_CHECKS")
            for fn in member.body if guarded else [member]:
                if isinstance(fn, functions) and fn.name.startswith("test"):
                    ids.append(f"{cls.name}.{fn.name}")
    # C's isolated runtime gives the first of these two historical methods
    # a distinct name before invoking unittest. Both must be accounted for.
    duplicate = "DesignTests.test_age_is_volatile_but_not_presence"
    if name == "scripts/tests/test_parity_lists.py" and ids.count(duplicate) == 2:
        ids[ids.index(duplicate)] += "_first"
    return sorted(ids)


def node_declarations(source: Path) -> list[str]:
    """Read literal titles and the two loop forms in the SDK lifecycle tests."""
    text = source.read_text(encoding="utf-8")
    ids = []
    for match in re.finditer(r"(?m)^[ \t]*(?:test|boundedTest|it)(?:\.\w+)?\(\s*([^\n]*)", text):
        title = match[1]
        literal = re.match(r"""('(?:\\.|[^'\\])*'|"(?:\\.|[^"\\])*")\s*,""", title)
        if literal:
            ids.append(ast.literal_eval(literal[1]))
            continue
        template = re.match(r"`([^`$]*)\$\{([^{}]+)\}`\s*,", title)
        require(template and source.name == "lifecycle.test.mjs", "full: unknown Node unit title")
        prefix, expression = template.groups()
        # sdk_rename computes its platform skip flag just inside the loop.
        loop = re.search(r"for \(const (\w+) of \[([^\]\n]+)\]\) \{\s*(?:const skip = [^;\n]+;\s*)?$",
                         text[:match.start()])
        require(loop, "full: missing Node unit loop")
        if expression == loop[1] == "mode" and re.fullmatch(r"'[\w-]+'(?:,\s*'[\w-]+')*", loop[2]):
            labels = re.findall(r"'([\w-]+)'", loop[2])
        else:
            choice = re.fullmatch(r"interrupt \? '([^']+)' : '([^']+)'", expression)
            require(choice and loop.groups() == ("interrupt", "true, false"), "full: unknown Node unit loop")
            labels = choice.groups()
        ids.extend(prefix + label for label in labels)
    return sorted(ids)


def inventory_paths(names: set[str]) -> str:
    """Bound diagnostics and only display simple repository-relative paths."""
    visible = [name for name in sorted(names) if len(name) <= 160 and re.fullmatch(r"[A-Za-z0-9_./-]+", name)
               and not Path(name).is_absolute() and ".." not in Path(name).parts and str(Path(name)) == name][:16]
    if len(visible) < len(names):
        visible.append(f"(+{len(names) - len(visible)} omitted)")
    return ", ".join(visible)


def unit_cases(root: Path, inventory: dict, files: set[str]) -> dict[str, list[str]]:
    """Reproduce C's reviewed unit IDs using checkout sources only."""
    groups = inventory["groups"]
    problems = []
    required = {name for name in files if Path(name).is_relative_to("scripts/qualification")
                and Path(name).match("test_*.py")}
    if not required <= groups["python"].keys():
        problems.append("full: unregistered qualification tests")
    result = {}
    missing = set()
    mismatches = set()
    for kind in ("python", "node"):
        for name, pin in groups[kind].items():
            # A path mismatch elsewhere must not hide a stale declaration.
            # Never consult a local file for a unit absent from the tracked set.
            if name not in files:
                missing.add(name)
                continue
            path = Path(name)
            source = root / path
            require(not path.is_absolute() and str(path) == name and ".." not in path.parts and source.resolve() == source
                    and source.is_file(), "full: unsafe unit test path")
            ids = python_declarations(source, name) if kind == "python" else node_declarations(source)
            if not ids or len(ids) != len(set(ids)) or canonical(pin) != canonical([len(ids), inventory_digest(ids)]):
                mismatches.add(name)
            result[f"{kind}:{name}"] = ids
    if missing:
        problems.append("full: missing unit sources: " + inventory_paths(missing))
    if mismatches:
        problems.append("full: unit declarations differ: " + inventory_paths(mismatches))
    require(not problems, "; ".join(problems))
    return result


def interop_cases(root: Path, inventory: dict) -> dict[str, list[str]]:
    """Recover Node compatibility checks without importing the suite on a write runner."""
    scenarios = inventory["groups"]["scenarios"]
    variants = scenarios.get(INTEROP_ENTRY, [])
    require(len(variants) == len(INTEROP_ARGS)
            and {v["id"]: v.get("args") for v in variants} == INTEROP_ARGS
            and all((v["proof"] == "interop") == (path == INTEROP_ENTRY)
                    for path, rows in scenarios.items() for v in rows), "full: wrong interop modes")
    for name in INTEROP_INPUTS:
        path = root / name
        require(path.resolve() == path and path.is_file(), "full: missing or unsafe interop input")

    def labels(code: str, *, template=False) -> list[str]:
        pattern = r"`\$\{prefix\}\.([a-z0-9-]+)`" if template else r"'([a-z0-9.-]+)'"
        calls = r"\bcheck\s*\(\s*report\s*,\s*"
        names = re.findall(calls + pattern + r"\s*,", code)
        require(names and len(names) == len(re.findall(calls, code)), "full: unknown interop check declaration")
        return names

    entry = (root / INTEROP_ENTRY).read_text(encoding="utf-8")
    client, _, main = entry.partition("export function cliVectors(")
    golden = read_record(root / CLI_GOLDEN)
    vectors = re.findall(r"^    \['([a-z0-9-]+)', \[", main, re.M)
    require(vectors and golden.get("baselineVersion") == "0.18.2"
            and vectors == [row["id"] for row in golden["vectors"]], "full: interop CLI vectors differ")
    require(main.count("check(report,") == 5 and main.count("check(report, 'reference.packages'") == 3
            and main.count("check(report, 'rust-binaries.available'") == 1
            and main.count("check(report, `${prefix}.${id}`") == 1, "full: unreviewed interop dispatch")
    helpers = root / "tests/node_compat"
    sdk, _, cli = (helpers / "integration.mjs").read_text(encoding="utf-8").partition("export async function exerciseLiveCli(")
    sdk_ids, cli_ids = labels(sdk, template=True), labels(cli, template=True)
    reference = ["reference.packages"]
    oracle = reference + labels(client) + ["node-cli." + key for key in vectors]
    differential = oracle + ["rust-cli." + key for key in vectors]
    checks = {
        "oracle": oracle, "differential": differential,
        "daemon": reference + labels((helpers / "daemon.mjs").read_text(encoding="utf-8")),
        "default": [*differential, "rust-binaries.available", *("node-sdk-to-rust." + key for key in sdk_ids),
                    *(prefix + key for prefix in ("node-cli-to-rust.", "rust-cli-to-node.") for key in cli_ids),
                    *labels((helpers / "relay.mjs").read_text(encoding="utf-8"))],
    }
    pins = {mode: [len(ids), inventory_digest(sorted(ids))] for mode, ids in checks.items()}
    require(all(len(ids) == len(set(ids)) for ids in checks.values())
            and canonical(inventory.get("interop_checks")) == canonical(pins), "full: interop checks differ from review")
    return checks


def shared_shards(inventory: dict) -> dict:
    """Derive portable shards from C's checked-in review without running any suite code."""
    def count(pin):
        require(isinstance(pin, list) and len(pin) == 2 and type(pin[0]) is int and pin[0] > 0,
                "full: invalid inventory count")
        return pin[0]

    # The live catalog and named-line expansion have no counts in inventory.json.
    # Both native signers check them in full. Compare their exact results below.
    expected = {fingerprint(name): (None, None) for name in PRODUCTS}
    groups = inventory["groups"]
    for kind in ("python", "node", "scenarios"):
        require(isinstance(groups[kind], dict) and groups[kind], "full: missing script family")
    for kind in ("python", "node"):
        for path, pin in groups[kind].items():
            expected[fingerprint(f"{kind}:{path}")] = (count(pin), None)
    for path, variants in groups["scenarios"].items():
        require(isinstance(variants, list) and variants, "full: missing scenario variants")
        for variant in variants:
            name, proof = variant["id"], variant["proof"]
            shard = f"scenario:{path}:{name}"
            key = fingerprint(shard)
            require(key not in expected, "full: duplicate scenario in inventory")
            if proof == "interop":
                expected[key] = (count(inventory["interop_checks"][name]), None)
            elif proof == "matrix":
                expected[key] = (count(inventory["matrix_cases"][path]), None)
            elif proof == "named-lines":
                expected[key] = (None, None)
            else:
                expected[key] = (1, fingerprint(shard + "#" + name))
    return expected


def check_downloaded_plans(root: Path, records: dict) -> None:
    """Recheck shared coverage in admit, recheck and check-assets, including the write job."""
    # Both builds enumerate the same unfiltered manifests. Only the native
    # libtest listings (including which targets are empty) may vary by runner.
    left_targets, right_targets = (records[f"package-{arch}"]["target_sha256"] for arch in ARCHES)
    require(left_targets == right_targets, "full: Cargo targets differ between architectures")
    reports = {arch: records[f"checks-{arch}-full"] for arch in ARCHES}
    # Receipt validation runs before the final source audit. Do not resolve
    # an omitted plan file from an ignored local copy or a linked directory.
    files = checkout_files(root)
    for name in (str(FULL / "inventory.json"), str(CATALOG / "history.json"), *sorted(INTEROP_INPUTS)):
        path = root / name
        require(name in files and path.resolve() == path and path.is_file(), f"full: untracked or unsafe plan input: {name}")
    inventory = read_record(root / FULL / "inventory.json")
    digest = inventory_digest(inventory)
    expected = shared_shards(inventory)
    declared = {fingerprint(shard): sorted(fingerprint(shard + "#" + key) for key in ids)
                for shard, ids in unit_cases(root, inventory, files).items()}
    # The oracle-only list is reviewed but not an extra execution mode.
    interop = interop_cases(root, inventory)
    interop_ledger = {}
    for mode in INTEROP_ARGS:
        shard = f"scenario:{INTEROP_ENTRY}:{mode}"
        interop_ledger[fingerprint(shard)] = sorted(fingerprint(shard + "#" + key) for key in interop[mode])
    owners = native_owners(inventory)
    history = read_record(root / CATALOG / "history.json")
    required_steps = {}
    for shard in PRODUCTS:
        declarations = history_declarations(history, shard.removeprefix("product:"))
        required_steps[fingerprint(shard)] = {
            fingerprint(shard + "#" + case) for row in declarations.values() for case in row.steps.values()
        }
    for arch, report in reports.items():
        require(report["inventory_sha256"] == digest, "full: inventory differs from checkout")
        ledger, native = report["passed_by_shard"], report["native_shards"]
        manual = check_target_index(native, report["empty_targets"], owners, records[f"package-{arch}"]["target_sha256"],
                                    arch, ledger.get(fingerprint(MANUAL_SHARD)))
        require(("manual_listing_sha256" in report) == manual and
                (not manual or report["manual_listing_sha256"] == fingerprint(canonical(manual_listing(arch)))),
                "full: missing or incorrect historical load listing")
        seen = set(expected)
        for keys in native.values():
            require(seen.isdisjoint(keys), "full: invalid native index")
            seen.update(keys)
        require(seen == ledger.keys(), "full: shard set differs from inventory and native index")
        for key, steps in required_steps.items():
            require(steps.issubset(ledger[key]), "full: missing historical step in product shard")
        passed = {case for ids in ledger.values() for case in ids}
        if arch != "aarch64" or not manual:
            require(fingerprint(MANUAL_SHARD + "#" + LOAD_GUARD) not in passed,
                    "full: unexpected historical load guard")
        for case, owner in owners.items():
            shard = case.partition("#")[0]
            key, pin = fingerprint(shard), fingerprint(case)
            if owner == "run":
                require(key in native[shard.partition(":")[0]] and pin in ledger[key],
                        "full: missing or misassigned required native case")
            else:
                require(pin not in passed, "full: excluded native case counted as passed")
        require(all(ledger[key] == ids for key, ids in declared.items()),
                "full: unit cases differ from checkout")
        require(all(ledger[key] == ids for key, ids in interop_ledger.items()),
                "full: interop cases differ from checkout")
        for key, (size, single) in expected.items():
            require(size is None or len(ledger[key]) == size, "full: shard count differs from inventory")
            require(single is None or ledger[key] == [single], "full: scenario differs from inventory")
    left, right = (r["passed_by_shard"] for r in reports.values())
    require(all(left[k] == right[k] for k in expected), "full: shared cases differ between architectures")
