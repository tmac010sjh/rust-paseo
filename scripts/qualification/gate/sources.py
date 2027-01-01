"""Check the inputs of a clean candidate checkout, not files from a developer home."""
from __future__ import annotations

import ast
from fnmatch import fnmatchcase
import hashlib
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

from evidence import (LOAD_MODULES, LOAD_PEER, ROOT, SUITES, WORKFLOW, GateError, checkout_files, file_digest, read_record,
                      read_snapshot, require)
from full_plan import (INTEROP_INPUTS, interop_cases, inventory_digest, inventory_paths, native_owners, node_declarations,
                       python_declarations, unit_cases)

PUBLISH = ".github/scripts/publish-candidate.sh"
# All three scripts run in the write step after the last checksum check.
# Reviewed at 00b8b1cd: same-commit no-op, ancestry and increasing version,
# literal assets, no clobber; the only new output is RELEASE_NOTES.md.
PUBLISH_PINS = {
    PUBLISH: "896609ad3c8f2678308170a329c1ca02573244ff471dc5976fa446582c58e2e6",
    ".github/scripts/resolve_release_version.py": "436e98d9d2727c4a76d61b5fdf4d47000b14b90572fd7e9c4fda6655ae93cf6e",
    ".github/scripts/generate_release_notes.py": "ff4612cd72eb0fc066ca4817714e56e4a18a69c18bce2fa0cdbd256e56fdcdad",
}
CATALOG = "scripts/product_cases/catalog"
COMMON = "scripts/product_cases/common"
HISTORY = f"{CATALOG}/history.json"
HISTORY_ARCHIVE = f"{CATALOG}/archived-sources.json"
HISTORY_LOADER = f"{COMMON}/history_sources.py"
# Reviewed public projection at a88bdf848. Neither catalog may silently move
# a required public document into the archive, even if both are re-pinned.
HISTORY_ARCHIVE_SHA256 = "bc64fd50b0f57cdeb22375e95f45ba5db03a820a9c7404c8362062a9b2eccd24"
PUBLIC_HISTORY = "docs/prd/bug-20261218-7ac681.md"
PLAN_EXPORT = f"{CATALOG}/export_plan.py"
REPORT_AUDIT = f"{CATALOG}/verify_report.py"
FULL = "scripts/qualification/full"
INVENTORY = f"{FULL}/inventory.json"
HOST_OPERATOR = Path("scripts/product_cases/host_operator")
PYTHON_FILES = {".py", ".pyw"}
NODE_FILES = {".js", ".ts", ".cjs", ".mjs", ".mts", ".cts", ".tsx", ".jsx"}
SCRIPT_EXTENSIONS = PYTHON_FILES | NODE_FILES | {".sh", ".bash", ".fish", ".zsh"}
# These are build/mutation utilities, not unittest methods (full/discover.py).
TOOL_FUNCTIONS = {
    "scripts/coverage95/execute.py": ["test_package"],
    "scripts/invariant_mutation/batch.py": ["test_file"],
    "scripts/invariant_mutation/panel.py": ["Case.test_path"],
}
# The historical perf probes require privileged tracepoints and an old release.
# The inventory being audited cannot itself authorize a new test exclusion.
MANUAL_PROBES = {
    "scripts/restart_perf/test_profile_reads.py": [
        "ReadCounters.test_offsets_lengths_and_thread_scope", "ReadCounters.test_pinned_projected_tail",
    ],
}
# Pi 0.60 rewrites the v3 header on the first reply to a reserved file.
# Keep the real CLI and both transcript readers on the same persistence contract.
FULL_TOOLS = {"@earendil-works/pi-coding-agent": "1.10.0", "playwright": "1.56.1"}
OPENCODE_VERSION = "1.19.6"
OPENCODE_INTEGRITY = {
    "arm64": "sha512-WnlZe6BgxKMeauniWrfiKNSq2tkz4FGwAdsBMeN5WPwsxURVu6Qm2eQuv1SvmJYGEmNKxyVfX3m1worvcP+c9Q==",
    "x64": "sha512-SUQS023u46+2+wMUej1Cm8VSFpHUd2c6cO4m2r7suRaCgrdIjR1iXr7ebl31xb/gHzaYS65xnj1fxRqHpzhU1A==",
}
OPENCODE_PACKAGES = {f"opencode-linux-{cpu}": OPENCODE_VERSION for cpu in OPENCODE_INTEGRITY}
FULL_NODE = "scripts/qualification/full/.node-version"
FULL_RUNTIME = "scripts/qualification/full/runtime.py"
# tests/node_compat/oracle.mjs reads this JSON at module initialization.
NODE_CORPUS = "tests/fixtures/node_compat/v0.18.2.json"
# The restart regression reads these non-script inputs from a shallow checkout.
# Pin the same historical record as full/runtime.py and its A/B input projection.
RESTART_PINS = {
    "scripts/restart_perf/evidence/round4.json": "c5ab70acdd4cf5b0926509a0876aafcf55ff0282a282d49ba555326036b80ddd",
    f"{FULL}/restart-inputs.ls-tree": "2ab8531ddee6307c1192ae53cacfc352bd49dc4ddf9909aa34e6f616213c9ef7",
}
PROFILES = {
    f"{CATALOG}/snapshot.json": ("oracle", "0.21.0"),
    f"{CATALOG}/legacy/snapshot.json": ("legacy", "0.18.2"),
}
SNAPSHOT_PINS = {
    "oracle": (f"{COMMON}/catalog.py", "SNAPSHOT_SHA256"),
    "legacy": (f"{COMMON}/legacy.py", "LEGACY_SHA256"),
}
UPSTREAM_PACKAGES = frozenset(("cli", "client", "protocol", "relay", "server"))
# A tracked import alone does not prove that the appropriate snapshot
# covers it. The reverse checks are exclusive to the current profile.
SHARED_DRIVERS = {
    "scripts/product_cases/run.py", HISTORY_LOADER,
    *(f"{COMMON}/{name}" for name in (
        "agent_connections.py", "agent-connections.mjs", "api.py", "browser-host.mjs", "browser_host.py",
        "candidate.py", "cli-peer.mjs", "cli_config.py", "cli_host.py", "cli_list.py", "cli_plugin.py",
        "config-journey.mjs", "config.py", "dispatch.py", "folder-journey.mjs", "obligations.py", "oracle.py",
        "process.py", "prompt_file.py", "regressions.py", "restart_inspect.py", "schedule.mjs", "schedule.py",
        "sdk.py", "sdk.mjs", "session-signals.mjs", "session_signals.py", "stored_agents.py", "wire.py",
        "workspace-title.mjs", "workspace-watch.mjs", "workspace_title.py", "workspace_watch.py")),
}
REVERSE_DRIVERS = {
    f"{COMMON}/{name}.py" for name in ("reverse", "extensions", "extension_actions", "extension_daemon",
                                    "extension_doctor", "extension_lists", "extension_placements",
                                    "extension_remote", "extension_restart", "extension_worker")
}
# JS imports and the tables selected by the two catalog loaders are not
# Python imports. Check their registration even when a snapshot is re-pinned.
SHARED_ASSETS = {
    HISTORY_ARCHIVE,
    "scripts/cli_outcomes/peer.py", "scripts/sdk_file/fixture.mjs", "scripts/sdk_file/observe.mjs",
    "scripts/sdk_folder/tree.mjs", f"{CATALOG}/folder-cases.json",
    *(f"{CATALOG}/export-{name}.mjs" for name in ("api", "config", "ws")),
}
VERSIONED_TABLES = (
    "agent-connections", "api-tree", "cli-config", "cli-host", "cli-list", "cli-tree", "config-cases",
    "config-tree", "sdk-cases", "session-signals", "workspace-title", "workspace-watch", "ws-tree",
)
PROFILE_ASSETS = {
    "oracle": {*SHARED_ASSETS, *(f"{CATALOG}/{name}.json" for name in
                                (*VERSIONED_TABLES, "cases", "cli-plugin", "reverse"))},
    # Both versions run export-cli.mjs. The legacy snapshot carries its pin.
    "legacy": {*SHARED_ASSETS, f"{CATALOG}/export-cli.mjs", f"{CATALOG}/legacy-cases.json",
               *(f"{CATALOG}/legacy/{name}.json" for name in VERSIONED_TABLES)},
}
AUDIT_REQUIREMENTS = "scripts/qualification/gate/requirements.txt"
YAML_VERSION = "6.0.2"
RUNTIME = {
    WORKFLOW,
    "Cargo.toml", "Cargo.lock", "LICENSE", "NOTICE", "scripts/release/pipeline.py", "scripts/release/deploy.py",
    *(f"scripts/qualification/gate/{name}.py" for name in ("verify", "wiring", "sources", "evidence", "failure", "full_plan")),
}
PRODUCT_INPUTS = {
    PLAN_EXPORT, REPORT_AUDIT, PUBLIC_HISTORY, "crates/paseo-cli/src/args.rs", "crates/paseo-protocol/src/schema.json",
    *SHARED_DRIVERS, *REVERSE_DRIVERS, *(loader for loader, _ in SNAPSHOT_PINS.values()), HISTORY, *PROFILES,
    *(f"{CATALOG}/{profile}/{name}" for profile, _ in PROFILES.values()
      for name in ("package.json", "package-lock.json")),
    *PROFILE_ASSETS["oracle"], *PROFILE_ASSETS["legacy"],
}
SUITE_INPUTS = {
    "full": {*(f"{FULL}/{name}.py" for name in (
                 "run", "discover", "reconcile", "ledger", "rust", "product", "runner", "scenarios", "interop",
                 "line_cases", "matrices", "host_operator", "extension_plan", "adapt", "python_leaf", "sdk_daemon", "lifecycle_peer", "browser")),
             INVENTORY, f"{FULL}/reporter.mjs", f"{FULL}/package.json", f"{FULL}/package-lock.json",
             "scripts/qualification/support/cargo_queue.py",
             "scripts/qualification/support/auto_deploy_preview.py",
             "scripts/qualification/support/cross_build.py", "sdk/rust/Cargo.toml", "sdk/rust/Cargo.lock", "sdk/rust/verify.py",
             NODE_CORPUS, *INTEROP_INPUTS, "scripts/metrics_contract/alerts.yml",
             "tests/node_compat/controlled-provider.py", "tests/node_compat/node-daemon-worker.mjs",
             "tests/node_compat/harness.mjs", "tests/node_compat/oracle.mjs", "tests/node_compat/wire.mjs",
             "scripts/relay_bridge_harness.mjs",
             AUDIT_REQUIREMENTS,
             "scripts/qualification/smoke/bundle.py", "scripts/qualification/smoke/supervise.py",
             FULL_RUNTIME, FULL_NODE, *RESTART_PINS, *PRODUCT_INPUTS},
    "smoke": {"scripts/qualification/smoke/run.py"},
    "load": {"scripts/qualification/load/run.py", *LOAD_MODULES.values(),
             "scripts/bench_high_concurrency.py", "scripts/benchlib/cpu_lifecycle.py",
             # LifecycleWorkers starts this sibling using Path.with_name, not an import.
             "scripts/benchlib/cpu_lifecycle_worker.py", LOAD_PEER},
}
WIRING_MODULES = frozenset(("test_gate", "test_sources", "test_checkout", "test_outputs", "test_full", "test_failure",
                            "test_assets", "test_load"))
AUDIT_INPUTS = {
    *RUNTIME, AUDIT_REQUIREMENTS, "scripts/tests/test_release_pipeline.py",
    *(f"scripts/qualification/gate/{name}.py" for name in WIRING_MODULES),
    # The wiring tests copy native sources, read the offline peer, run the
    # benchmark model via runpy and check the Python publisher pins.
    "crates/paseo-cli/Cargo.toml", "crates/paseo-cli/src/lib.rs", "sdk/rust/Cargo.toml", "sdk/rust/src/lib.rs",
    LOAD_MODULES["benchlib.model"], LOAD_PEER, *(name for name in PUBLISH_PINS if name.endswith(".py")),
}
REQUIRED = {*AUDIT_INPUTS, *PUBLISH_PINS, *(source for suite in SUITES for source in SUITE_INPUTS[suite])}


def local_imports(path: Path, tree: ast.Module, files: set[str]):
    """Follow suite-local, scripts/ and package-relative imports, incl. namespace packages."""
    bases = [path.parent, Path("scripts"), Path("scripts/qualification"), Path(".")]
    if path.is_relative_to("scripts/product_cases"):
        bases.insert(0, Path(COMMON))
    if str(path) in (PLAN_EXPORT, REPORT_AUDIT):
        # Both catalog CLIs prepend product_cases/ to import its own run.py.
        bases.insert(0, path.parent.parent)
    if str(path) in (f"{FULL}/extension_plan.py", f"{FULL}/adapt.py", f"{FULL}/product.py"):
        bases.insert(0, Path(COMMON))
    if str(path) == f"{FULL}/adapt.py":
        bases.insert(0, Path("scripts/metrics_contract"))
    if path.parent in (Path("scripts/tui_resize"), Path("scripts/tui_retention")):
        bases.insert(0, Path("scripts/tui"))
    if str(path) == FULL_RUNTIME:
        # C imports the archive and process helpers from D before any local modules.
        bases.insert(0, path.parent.parent / "smoke")
    if path == Path(".github/scripts/candidate.py"):
        # The public candidate tests load this helper, which prepends scripts/release.
        bases.insert(0, Path("scripts/release"))
    if path.is_relative_to("scripts/qualification"):
        bases.append(Path("scripts/release"))
    if path.is_relative_to("scripts/qualification/gate"):
        bases.append(Path("scripts/tests"))
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            modules = [alias.name for alias in node.names]
            level = 0
        elif isinstance(node, ast.ImportFrom):
            level = node.level
            modules = [node.module] if node.module else [alias.name for alias in node.names]
        else:
            continue
        for module in modules:
            if not level and module.split(".")[0] in sys.stdlib_module_names:
                continue
            if module == "yaml" and str(path) in ("scripts/qualification/gate/wiring.py", "scripts/metrics_contract/test_contract.py"):
                continue  # Pinned and installed on the audit and full runners.
            search = [path.parents[level - 1]] if level else bases
            if not level and path.is_relative_to("scripts/product_cases") and module.partition(".")[0] == "projects":
                # The product runner and sdk_specs load this namespace from
                # product_cases/, not a same-named module elsewhere in scripts/.
                search = [Path("scripts/product_cases")]
            for base in search:
                candidate = base.joinpath(*module.split("."))
                source = str(candidate.with_suffix(".py"))
                if source in files:
                    yield source
                    break
                init = str(candidate / "__init__.py")
                if init in files:
                    yield init
                    # from package import name can refer to a symbol OR a module.
                    if isinstance(node, ast.ImportFrom):
                        for alias in node.names:
                            child = str(candidate / f"{alias.name}.py")
                            if child in files:
                                yield child
                    break
                if isinstance(node, ast.ImportFrom) and node.module:
                    children = [str(candidate / f"{alias.name}.py") for alias in node.names]
                    if all(child in files for child in children):
                        yield from children
                        break
            else:
                raise GateError(f"{path}: import not present in public sources: {module}")


def tracked_input(root: Path, name: str, files: set[str]) -> Path:
    path = root / name
    require(name in files and path.resolve() == path and path.is_file()
            and (path.stat().st_size > 0 or path.name == "__init__.py"),
            f"untracked, missing, empty or linked source: {name}")
    return path


def literal_test_path(node: ast.AST | None, source: Path, names: dict[str, Path | None]) -> Path | None:
    """Resolve paths lexically. Never call resolve() or import a test on the host."""
    match node:
        case ast.Name(id=name):
            return names.get(name)
        case ast.Constant(value=str(part)):
            return Path(part)
        case ast.Call(func=ast.Name(id="Path"), args=[ast.Name(id="__file__")]):
            return source
        case ast.Call(func=ast.Name(id="Path"), args=args):
            if all(isinstance(arg, ast.Constant) and isinstance(arg.value, str) for arg in args):
                return Path(*(arg.value for arg in args))
        case ast.Call(func=ast.Attribute(value=base, attr="resolve"), args=[], keywords=[]):
            if literal_test_path(base, source, names) == source:
                return source
        case ast.Subscript(value=ast.Attribute(value=base, attr="parents"), slice=ast.Constant(value=int(index))):
            if literal_test_path(base, source, names) == source and 0 <= index < len(source.parents):
                return source.parents[index]
        case ast.BinOp(left=left, op=ast.Div(), right=right):
            base = literal_test_path(left, source, names)
            part = literal_test_path(right, source, names)
            if base is not None and part is not None:
                return base / part
    return None


def imported_peer_path(root: Path, files: set[str], driver: str) -> Path | None:
    tree = ast.parse(tracked_input(root, driver, files).read_bytes(), filename=driver)
    names = {}
    for stmt in tree.body:
        if isinstance(stmt, (ast.Assign, ast.AnnAssign)):
            targets = stmt.targets if isinstance(stmt, ast.Assign) else [stmt.target]
            for target in targets:
                if isinstance(target, ast.Name):
                    names[target.id] = literal_test_path(stmt.value, Path(driver), names)
    return names.get("PEER")


def discovery_paths(tree: ast.Module, source: Path, root: Path, files: set[str]):
    """Follow module-level bindings in order, only requiring paths consumed by loaders."""
    names = {}
    helpers = {}
    loaders = set()

    def resolve(node):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id in helpers:
            helper = helpers[node.func.id]
            if not node.args and len(helper.body) == 1 and isinstance(helper.body[0], ast.Return):
                return literal_test_path(helper.body[0].value, source, names)
            # The preview helper can fall back to a linked worktree's private
            # common directory. Only its first, public checkout branch qualifies.
            if (helper.name == "_preview_script" and len(node.args) == 1
                    and literal_test_path(node.args[0], source, names) == Path(".")):
                match helper.body:
                    case [ast.Assign(targets=[ast.Name(id="relative")], value=relative),
                          ast.Assign(targets=[ast.Name(id="local")], value=ast.BinOp(
                              left=ast.Name(id="root"), op=ast.Div(), right=ast.Name(id="relative"))),
                          ast.If(test=condition, body=[ast.Return(value=ast.Name(id="local"))]), *_]:
                        if ast.unparse(condition) == "local.is_file() or not (root / '.git').is_file()":
                            return literal_test_path(relative, source, names)
            return None
        return literal_test_path(node, source, names)

    for stmt in tree.body:
        if isinstance(stmt, ast.FunctionDef):
            helpers[stmt.name] = stmt
        elif isinstance(stmt, ast.ImportFrom) and not stmt.level:
            for alias in stmt.names:
                key = alias.asname or alias.name
                if stmt.module == "importlib.util" and alias.name == "spec_from_file_location":
                    loaders.add(key)
                if stmt.module == "benchlib.release" and alias.name == "PEER":
                    driver = LOAD_MODULES[stmt.module]
                    yield driver
                    names[key] = imported_peer_path(root, files, driver)
        elif isinstance(stmt, (ast.Assign, ast.AnnAssign)):
            call = stmt.value
            if isinstance(call, ast.Call) and (
                    isinstance(call.func, ast.Attribute) and call.func.attr == "spec_from_file_location"
                    or isinstance(call.func, ast.Name) and call.func.id in loaders):
                location = call.args[1] if len(call.args) > 1 else next(
                    (kw.value for kw in call.keywords if kw.arg == "location"), None)
                path = resolve(location)
                require(path is not None and ".." not in path.parts and path.suffix == ".py"
                        and (path.is_relative_to("scripts") or path.is_relative_to(".github/scripts")),
                        f"{source}:{stmt.lineno}: unresolved public test loader")
                yield str(path)
            targets = stmt.targets if isinstance(stmt, ast.Assign) else [stmt.target]
            for target in targets:
                if isinstance(target, ast.Name):
                    names[target.id] = resolve(call)


def release_test_imports(root: Path, files: set[str], *, problems: list[str] | None = None) -> set[str]:
    """Find public tools loaded at test discovery, without importing host utilities."""
    inputs = set()
    for name in sorted(files):
        if not re.fullmatch(r"scripts/tests/test_[^/]+\.py", name):
            continue
        try:
            data = tracked_input(root, name, files).read_bytes()
            if b"spec_from_file_location" in data:
                inputs.update(discovery_paths(ast.parse(data, filename=name), Path(name), root, files))
        except (ValueError, OSError, SyntaxError) as error:
            if problems is None:
                raise
            problems.append(f"release test imports: {error}")
    return inputs


def verify_npm(manifest: dict, lock: dict, version: str) -> None:
    cli = "@getpaseo/cli"
    packages = lock.get("packages")
    require(isinstance(packages, dict) and all(isinstance(v, dict) for v in packages.values()),
            "invalid product npm lock")
    require(manifest.get("dependencies") == packages.get("", {}).get("dependencies") == {cli: version},
            f"product npm lock must pin {cli}@{version}")
    # Mirror oracle.runtime_base() for the public npm layout. A nested
    # legacy server selects the nested siblings for all non-CLI imports.
    base = "node_modules/@getpaseo"
    nested = f"{base}/cli/node_modules/@getpaseo"
    runtime = nested if f"{nested}/server" in packages else base
    require(runtime == base or version == "0.18.2", "unexpected nested current npm runtime")
    for name in sorted(UPSTREAM_PACKAGES):
        path = f"{base if name == 'cli' else runtime}/{name}"
        require(packages.get(path, {}).get("version") == version,
                f"product npm lock must pin @getpaseo/{name}@{version}")
    verify_registry(packages)


def verify_registry(packages: dict) -> None:
    for name, entry in packages.items():
        if name:
            require(str(entry.get("resolved")).startswith("https://registry.npmjs.org/")
                    and re.fullmatch(r"sha512-[A-Za-z0-9+/]{86}==", str(entry.get("integrity"))),
                    "npm dependency lacks public registry URL or integrity")


def check_source_pin(root: Path, files: set[str], loader: str, symbol: str, name: str, digest: str) -> None:
    """Read a reviewed constant without importing product code on a write runner."""
    tree = ast.parse(tracked_input(root, loader, files).read_bytes(), filename=loader)
    pins = [node.value for node in tree.body if isinstance(node, ast.Assign)
            and any(isinstance(target, ast.Name) and target.id == symbol for target in node.targets)]
    require(len(pins) == 1 and isinstance(pins[0], ast.Constant) and pins[0].value == digest,
            f"{name} does not match {loader} {symbol}")


def history_inputs(root: Path, files: set[str]) -> set[str]:
    """Verify both archived fingerprints and every present source, without loading host files."""
    pins = read_record(tracked_input(root, HISTORY, files)).get("sources_sha256")
    require(isinstance(pins, dict) and pins, "missing historical regression source pins")
    # Derive paths from Git, never from an untrusted filename in history.json.
    pattern = "bug-*.md"
    sources = {Path(name).name: name for name in files if name.startswith("docs/prd/")
               and name.count("/") == 2 and fnmatchcase(Path(name).name, pattern)}
    # The product runner globs the working directory, including Git-ignored
    # entries. List names only, before opening any file, and fail on I/O errors.
    directory = root / "docs/prd"
    require(not directory.parent.is_symlink() and not directory.is_symlink(),
            "linked historical regression directory")
    try:
        actual = {name for name in os.listdir(directory) if fnmatchcase(name, pattern)}
    except OSError as error:
        raise GateError("cannot enumerate historical regression directory") from error
    require(actual == sources.keys(),
            f"historical regression directory differs: missing={len(sources.keys() - actual)}, "
            f"untracked={len(actual - sources.keys())}")
    archived, digest = read_snapshot(tracked_input(root, HISTORY_ARCHIVE, files))
    require(digest == HISTORY_ARCHIVE_SHA256, "unreviewed historical source archive")
    check_source_pin(root, files, HISTORY_LOADER, "ARCHIVE_DIGEST", HISTORY_ARCHIVE, digest)
    expected = sources.keys() | archived.keys()
    require(expected == pins.keys(),
            f"historical regression sources differ: missing={len(pins.keys() - expected)}, "
            f"unregistered={len(expected - pins.keys())}")
    require(PUBLIC_HISTORY in sources.values(), "missing public historical regression source")
    require(all(pins[name] == value for name, value in archived.items()),
            "archived historical regression digest mismatch")
    for filename, name in sources.items():
        require(not (directory / filename).is_symlink(), "linked source in historical regression directory")
        path = tracked_input(root, name, files)
        require(hashlib.sha256(path.read_bytes()).hexdigest() == pins[filename],
                f"historical regression digest mismatch: {name}")
    return {HISTORY_ARCHIVE, HISTORY_LOADER, *sources.values()}


def catalog_inputs(root: Path, files: set[str], snapshot: str) -> set[str]:
    """Both snapshots resolve their file keys relative to catalog/, including SDK fixtures."""
    profile, version = PROFILES[snapshot]
    record, snapshot_hash = read_snapshot(tracked_input(root, snapshot, files))
    require(type(record.get("schema_version")) is int and record["schema_version"] == 2,
            f"unknown product snapshot schema in {snapshot}")
    plan = record.get("plan_sha256")
    require(isinstance(plan, str) and re.fullmatch(r"[0-9a-f]{64}", plan), f"invalid plan digest in {snapshot}")
    packages = record.get("packages")
    require(isinstance(packages, dict) and packages.keys() == UPSTREAM_PACKAGES
            and all(isinstance(pin, str) and re.fullmatch(r"[0-9a-f]{64}", pin) for pin in packages.values()),
            f"invalid upstream package pins in {snapshot}")
    digests = record.get("files")
    require(isinstance(digests, dict) and digests, f"missing file pins in {snapshot}")
    inputs = set()
    for relative, digest in digests.items():
        name = os.path.normpath(f"{CATALOG}/{relative}")
        require(not Path(relative).is_absolute() and not name.startswith("../") and name not in inputs,
                f"invalid or duplicate source path in {snapshot}")
        path = tracked_input(root, name, files)
        require(hashlib.sha256(path.read_bytes()).hexdigest() == digest, f"catalog digest mismatch: {name}")
        inputs.add(name)
    manifest, lock = (f"{CATALOG}/{profile}/{file}" for file in ("package.json", "package-lock.json"))
    require({manifest, lock} <= inputs, f"{snapshot} must cover both npm inputs for {profile}")
    require(HISTORY in inputs, f"{snapshot} must cover history.json")
    missing = SHARED_DRIVERS - inputs
    require(not missing, f"{snapshot} missing shared driver pins: {', '.join(sorted(missing))}")
    if profile == "oracle":
        missing = REVERSE_DRIVERS - inputs
        require(not missing, f"{snapshot} missing reverse driver pins: {', '.join(sorted(missing))}")
    missing = PROFILE_ASSETS[profile] - inputs
    require(not missing, f"{snapshot} missing product asset pins: {', '.join(sorted(missing))}")
    loader, symbol = SNAPSHOT_PINS[profile]
    check_source_pin(root, files, loader, symbol, snapshot, snapshot_hash)
    verify_npm(read_record(root / manifest), read_record(root / lock), version)
    return inputs | {loader}


def check_host_operator(source: Path, scenarios: dict) -> None:
    """Match full/host_operator.declared without importing it on the publish runner."""
    tree = ast.parse(source.read_bytes(), filename=source.name)
    tables = [node.value for node in tree.body if isinstance(node, ast.Assign)
              and any(isinstance(t, ast.Name) and t.id == "OPERATIONS" for t in node.targets)]
    require(len(tables) == 1 and isinstance(tables[0], ast.Dict)
            and all(isinstance(k, ast.Constant) and isinstance(k.value, str) and k.value.strip()
                    for k in tables[0].keys), "full: expected literal host operator modes")
    # Keep the declaration order and detect duplicate keys before building a dict.
    modes = [key.value for key in tables[0].keys]
    require("default" in modes and len(modes) == len(set(modes)), "full: invalid host operator modes")
    expected = {
        f"{HOST_OPERATOR}/probe.mjs": [
            {"id": mode, "args": ["{debug}"] + ([] if mode == "default" else ["--" + mode]), "proof": "host-operator"}
            for mode in modes
        ],
        f"{HOST_OPERATOR}/delivery.mjs": [{"id": "delivery", "args": [], "proof": "host-operator"}],
    }
    actual = {path: rows for path, rows in scenarios.items() if any(v["proof"] == "host-operator" for v in rows)}
    require(actual == expected, "full: host operator scenarios differ from checkout")


def check_scenario_sources(root: Path, scripts: set[str], inventory: dict) -> None:
    """Verify full's scenario declarations without importing drivers in publish."""
    scenarios = inventory["groups"]["scenarios"]
    require(inventory.get("matrix_sha256") == inventory_digest(scenarios),
            "full: scenario matrix differs from review")
    for variants in scenarios.values():
        require(isinstance(variants, list) and variants and all(
            isinstance(v, dict) and "case_ids" not in v
            and all(isinstance(v.get(k), str) and v[k].strip() for k in ("id", "proof")) for v in variants),
            "full: invalid scenario declarations")
        require(len({v["id"] for v in variants}) == len(variants), "full: duplicate scenario ID")

    # matrices.py enumerates the I/O cases from four modules, not from
    # io_recovery/verify.py. The remaining three drivers declare cases directly.
    drivers = {f"scripts/{name}/verify.py" for name in ("async_lifetime", "peer_turns", "upgrade_recovery")}
    matrix = drivers | {"scripts/io_recovery/verify.py"}
    cases = inventory.get("matrix_cases")
    require(isinstance(cases, dict) and cases.keys() == matrix
            and {path for path, rows in scenarios.items() if any(v["proof"] == "matrix" for v in rows)} == matrix
            and all(len(scenarios[path]) == 1 and scenarios[path][0]["id"] == "default" for path in matrix),
            "full: incomplete or unexpected matrix cases")
    require(all(isinstance(pin, list) and len(pin) == 2 and type(pin[0]) is int and pin[0] > 0
                and isinstance(pin[1], str) and re.fullmatch("[0-9a-f]{64}", pin[1]) for pin in cases.values()),
            "full: invalid matrix case registration")
    lines = {name for name, variants in scenarios.items() if any(v["proof"] == "named-lines" for v in variants)}
    require("crates/paseo-daemon/tests/queue_reconnect.mjs" in lines, "full: missing queue reconnect checks")
    check_host_operator(tracked_input(root, f"{FULL}/host_operator.py", scripts), scenarios)
    expected = {
        "matrix_sources": {*drivers, "scripts/upgrade_recovery/fixtures.py", "scripts/upgrade_recovery/interrupt.py",
                           *(f"scripts/io_recovery/{name}.py" for name in ("archive", "matrix", "oracle", "probe"))},
        "line_sources": lines | {"scripts/tui_retention/replay.py", "tests/web-project-folders.mjs",
                                 "crates/paseo-daemon/tests/fixtures/provider_peer.py"},
        "host_operator_sources": {name for name in scripts if Path(name).parent == HOST_OPERATOR
                                  and name.endswith((".mjs", ".py"))},
    }
    for group, paths in expected.items():
        pins = inventory.get(group)
        require(paths and paths <= scripts and isinstance(pins, dict) and pins.keys() == paths,
                f"full: incomplete or unexpected {group}")
        require(all(file_digest(root / name) == pins[name] for name in paths),
                f"full: changed {group}")


def check_rust_sources(root: Path, files: set[str], inventory: dict) -> None:
    """Match full/discover.py's declaration index, independently of native libtest discovery."""
    declarations = []
    ignored = {}
    for name in sorted(n for n in files if n.endswith(".rs")):
        path = root / name
        require(path.resolve() == path and path.is_file(), f"full: unsafe Rust source: {name}")
        source = path.read_text(encoding="utf-8")
        tests = re.findall(r"#\s*\[\s*(?:\w+::)*test\b[^]]*\]\s*"
                           r"(?:(?:#\s*\[[^]]*\]|//[^\n]*)\s*)*(?:async\s+)?fn\s+(\w+)", source)
        # Files without a declaration and repeated names in different modules
        # are both significant in the reviewed index.
        declarations.append((name, sorted(tests)))
        reasons = re.findall(r'#\s*\[\s*ignore\s*=\s*"([^"\n]+)"\s*\]\s*(?:async\s+)?fn\s+(\w+)', source)
        require(len(reasons) == len(re.findall(r"#\s*\[\s*ignore\b", source))
                and not re.search(r"#\s*\[\s*cfg_attr\s*\([^]]*\bignore\b[^]]*\)\s*\]", source),
                f"full: unexplained Rust ignore in {name}")
        for reason, test in reasons:
            key = f"{name}#{test}"
            require(key not in ignored, f"full: duplicate Rust ignore in {name}")
            ignored[key] = reason
    require(declarations and inventory.get("rust_declarations") == inventory_digest(declarations),
            "full: Rust test declarations differ from review")
    require(ignored == inventory.get("ignored"), "full: Rust ignore declarations differ from review")
    native_owners(inventory)


def check_script_roles(root: Path, scripts: set[str], inventory: dict) -> None:
    groups = inventory["groups"]
    for kind in ("manual", "aggregate"):
        require(all(isinstance(reason, str) and reason.strip() for reason in groups[kind].values()),
                f"full: missing {kind} justification")
    probes = {name: ids for name, ids in MANUAL_PROBES.items() if name in groups["manual"]}
    require(inventory.get("manual_python") == probes, "full: unreviewed manual Python exclusions")
    for name in sorted(scripts):
        path = root / name
        suffix = path.suffix.lower()
        if name in groups["python"] or name in groups["node"]:
            expected = PYTHON_FILES if name in groups["python"] else NODE_FILES
            require(suffix in expected, f"full: wrong unit test language: {name}")
        elif suffix in PYTHON_FILES:
            expected = probes.get(name, TOOL_FUNCTIONS.get(name, []))
            require(python_declarations(path, name) == expected, f"full: unclassified Python tests: {name}")
        elif suffix in NODE_FILES:
            require("node:test" not in path.read_text(encoding="utf-8") and not node_declarations(path),
                    f"full: unclassified Node tests: {name}")


def check_script_inventory(root: Path, files: set[str], inventory: dict) -> None:
    # Check C's coverage without importing its code on the write runner.
    # Detailed declaration and matrix discovery runs on each native runner.
    groups = inventory.get("groups")
    require(isinstance(groups, dict) and set(groups) == {"aggregate", "manual", "helpers", "python", "node", "scenarios"}
            and all(isinstance(g, list if k == "helpers" else dict) and g for k, g in groups.items()),
            "full: incomplete script inventory")
    listed = [name for group in groups.values() for name in group]
    require(all(isinstance(name, str) for name in listed) and len(set(listed)) == len(listed),
            "full: invalid or duplicate inventory path")
    scripts = set()
    for name in files - {""}:
        path = Path(name)
        if path.suffix.lower() in SCRIPT_EXTENSIONS or path.name == "_rust-paseo":
            tracked_input(root, name, files)
            scripts.add(name)
        elif not path.suffix:
            source = root / name
            require(source.is_file() and source.resolve() == source, "full: unsafe script candidate")
            with source.open("rb") as stream:
                if stream.read(2) == b"#!":
                    scripts.add(name)
    registered = set(listed)
    problems = []
    if scripts != registered:
        missing, extra = registered - scripts, scripts - registered
        problems.append(f"full: script inventory differs: missing={len(missing)}, unregistered={len(extra)}")
        if missing:
            problems.append("missing registered scripts: " + inventory_paths(missing))
        if extra:
            problems.append("unregistered scripts: " + inventory_paths(extra))
    else:
        check_scenario_sources(root, scripts, inventory)
        require(INTEROP_INPUTS <= files, "full: untracked interop input")
        interop_cases(root, inventory)
        check_script_roles(root, scripts, inventory)
    # Unit pins are independent of new scripts and missing manual tools.
    try:
        unit_cases(root, inventory, scripts)
    except (ValueError, OSError, SyntaxError) as error:
        problems.append(str(error))
    require(not problems, "; ".join(problems))


def check_inventory(root: Path, files: set[str], inventory: dict) -> None:
    # An incomplete script export must not hide an independently stale Rust index.
    problems = []
    for check in (check_script_inventory, check_rust_sources):
        try:
            check(root, files, inventory)
        except (ValueError, OSError, SyntaxError) as error:
            problems.append(str(error))
    require(not problems, "; ".join(problems))


def full_node_version(path: Path) -> str:
    data = path.read_bytes()
    require(re.fullmatch(rb"[1-9][0-9]*\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\n?", data),
            "full: expected an exact Node version")
    return data.decode("ascii").rstrip("\n")


def leaf_path_filters(tree: ast.Module) -> set[ast.Constant]:
    """Find scripts / 'tests/...' values used only to compare the current test's path."""
    filters = set()
    for function in tree.body:
        if not isinstance(function, ast.FunctionDef) or function.name != "main":
            continue
        compared = set()
        for node in ast.walk(function):
            if (isinstance(node, ast.Compare) and isinstance(node.left, ast.Name) and node.left.id == "path"
                    and len(node.ops) == 1):
                right = node.comparators[0]
                if isinstance(node.ops[0], ast.Eq):
                    compared.add(right)
                elif isinstance(node.ops[0], ast.In) and isinstance(right, ast.Tuple):
                    compared.update(right.elts)
        for stmt in function.body:
            if (isinstance(stmt, ast.Assign) and len(stmt.targets) == 1 and isinstance(stmt.targets[0], ast.Name)
                    and isinstance(stmt.value, ast.BinOp) and isinstance(stmt.value.op, ast.Div)
                    and isinstance(stmt.value.left, ast.Name) and stmt.value.left.id == "scripts"
                    and isinstance(stmt.value.right, ast.Constant)):
                uses = {node for node in ast.walk(function) if isinstance(node, ast.Name)
                        and isinstance(node.ctx, ast.Load) and node.id == stmt.targets[0].id}
                if uses and uses <= compared:
                    filters.add(stmt.value.right)
    return filters


def lifecycle_inputs(root: Path, files: set[str], tree: ast.Module):
    """Check the Rust module injected into CLI tests by full's disposable checkout."""
    owners = [node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == "lifecycle_owners"]
    if not owners and not any(isinstance(node, ast.Name) and node.id == "CLI_CRASH" for node in ast.walk(tree)):
        return  # The earlier public runtime has no ownership rewrite.

    helper = f"{FULL}/lifecycle.rs"
    yield helper
    # Inspect the actual Rust path attribute, never follow a path from the loader.
    includes = [match for fn in owners for node in ast.walk(fn)
                if isinstance(node, ast.AugAssign) and isinstance(node.op, ast.Add)
                and isinstance(node.target, ast.Name) and node.target.id == "data"
                and isinstance(node.value, ast.Constant) and isinstance(node.value.value, bytes)
                for match in re.findall(rb'#\[path\s*=\s*"([^"]+)"\]\s*mod owned;', node.value.value)]
    require(len(owners) == 1 and includes == [b"../../../" + helper.encode()],
            "full: missing or unexpected CLI lifecycle include")

    bindings = [node.value for node in tree.body if isinstance(node, ast.Assign)
                and any(isinstance(target, ast.Name) and target.id == "CLI_CRASH" for target in node.targets)]
    expected = {"crates/paseo-cli/tests/lifecycle.rs", "crates/paseo-cli/tests/lifecycle/agent_identity.rs"}
    require(len(bindings) == 1 and isinstance(bindings[0], ast.Dict) and len(bindings[0].keys) == len(expected),
            "full: invalid CLI_CRASH declaration")
    table = bindings[0]
    pins = {key.value: row.elts[0].value for key, row in zip(table.keys, table.values)
            if isinstance(key, ast.Constant) and isinstance(row, ast.Tuple) and len(row.elts) == 2
            and isinstance(row.elts[0], ast.Constant)}
    require(pins.keys() == expected, "full: unexpected CLI_CRASH sources")
    for name in sorted(expected):
        path = tracked_input(root, name, files)
        require(pins[name] == file_digest(path), f"full: cli_crash_fixture_drift: {name}")
        yield name


def source_dependencies(root: Path, name: str, files: set[str]):
    path = tracked_input(root, name, files)
    if name in RESTART_PINS:
        require(hashlib.sha256(path.read_bytes()).hexdigest() == RESTART_PINS[name],
                f"full: restart regression input differs: {name}")
    if name in PUBLISH_PINS:
        require(hashlib.sha256(path.read_bytes()).hexdigest() == PUBLISH_PINS[name],
                f"unreviewed publisher {name}: check idempotency, Latest guards and release assets")
    if name == AUDIT_REQUIREMENTS:
        # pip accepts includes, URLs and index options in requirements files.
        # Only the reviewed dependency may be installed on either runner.
        require(path.read_bytes() == f"PyYAML=={YAML_VERSION}\n".encode("ascii"), "unreviewed gate requirements")
    elif name == FULL_NODE:
        full_node_version(path)
    elif name == NODE_CORPUS:
        require(read_record(path).get("baselineVersion") == "0.18.2", "full: wrong Node compatibility corpus")
    elif name == f"{FULL}/package-lock.json":
        manifest = read_record(tracked_input(root, f"{FULL}/package.json", files))
        packages = read_record(path).get("packages")
        require(isinstance(packages, dict) and all(isinstance(p, dict) for p in packages.values())
                and manifest.get("dependencies") == packages.get("", {}).get("dependencies") == FULL_TOOLS
                and all(packages.get(f"node_modules/{k}", {}).get("version") == v for k, v in FULL_TOOLS.items()),
                "full: missing or unreviewed fixture versions")
        # npm selects the host CPU. Both Linux archives must remain in the lock.
        require(manifest.get("optionalDependencies") == packages[""].get("optionalDependencies") == OPENCODE_PACKAGES,
                "full: missing or unreviewed OpenCode packages")
        for cpu, integrity in OPENCODE_INTEGRITY.items():
            package = f"opencode-linux-{cpu}"
            pin = packages.get(f"node_modules/{package}", {})
            url = f"https://registry.npmjs.org/{package}/-/{package}-{OPENCODE_VERSION}.tgz"
            require(pin.get("version") == OPENCODE_VERSION and pin.get("cpu") == [cpu] and pin.get("os") == ["linux"]
                    and pin.get("optional") is True and pin.get("resolved") == url and pin.get("integrity") == integrity,
                    "full: missing or unreviewed OpenCode archive")
        engines = {"node": full_node_version(tracked_input(root, FULL_NODE, files))}
        require(manifest.get("engines") == engines, "full: package.json disagrees with .node-version")
        require(packages[""].get("engines") == engines, "full: package-lock.json disagrees with .node-version")
        verify_registry(packages)
    elif name == INVENTORY:
        check_inventory(root, files, read_record(path))
    elif name == HISTORY:
        yield from history_inputs(root, files)
    elif name in PROFILES:
        yield from catalog_inputs(root, files, name)
    elif path.suffix == ".py":
        tree = ast.parse(path.read_bytes(), filename=name)
        if not name.startswith("scripts/qualification/gate/"):
            # Gate commands are explicit in REQUIRED. Ignore test data literals.
            # Discover subprocess paths even if a Python import is missing.
            leaf = name == f"{FULL}/python_leaf.py"
            filters = leaf_path_filters(tree) if leaf else set()
            for node in ast.walk(tree):
                if (isinstance(node, ast.BinOp) and isinstance(node.op, ast.Div)
                        and isinstance(node.left, ast.Name) and node.left.id == "HERE"
                        and isinstance(node.right, ast.Constant) and isinstance(node.right.value, str)
                        and node.right.value.endswith((".py", ".js", ".mjs", ".sh"))):
                    yield str(Path(name).parent / node.right.value)
                elif (isinstance(node, ast.Constant) and isinstance(node.value, str)
                      and node.value.startswith(("scripts/", "tests/", ".github/scripts/"))
                      and node.value.endswith((".py", ".js", ".mjs", ".sh"))):
                    if leaf and node.value.startswith("tests/"):
                        # C also recognizes a host-only queue test here. A
                        # registered module remains mandatory via inventory.
                        relative = "scripts/" + node.value
                        if (relative != "scripts/tests/test_workspace_artifacts.py"
                                or node not in filters or relative in files):
                            yield relative
                    else:
                        yield node.value
        yield from local_imports(Path(name), tree, files)
        if name == FULL_RUNTIME:
            yield from lifecycle_inputs(root, files, tree)


def source_graph(root: Path, files: set[str], entrypoints: set[str]) -> set[str]:
    # Keep walking independent inputs after a failure. Never return a partial graph.
    pending = set(entrypoints)
    seen = set()
    problems = []
    while pending:
        name = pending.pop()
        if name in seen:
            continue
        seen.add(name)
        try:
            pending.update(source_dependencies(root, name, files))
        except (ValueError, OSError, SyntaxError) as error:
            problems.append(f"{name}: {error}")
    require(not problems, "; ".join(sorted(problems)))
    return seen


def check_tracked(root: Path) -> None:
    # Status trusts cached stat information, assume-unchanged and skip-worktree.
    # Compare to HEAD with a disposable, fully populated index. Never replace
    # the checkout's index or print a diff, even if a tracked input is missing.
    with tempfile.TemporaryDirectory() as temp:
        env = dict(os.environ, GIT_INDEX_FILE=str(Path(temp).resolve() / "index"))
        git = ["git", "-c", "core.sparseCheckout=false", "-c", "core.ignoreStat=false",
               "-c", "core.fsmonitor=false", "-c", "core.splitIndex=false"]
        for args in (("read-tree", "HEAD"), ("diff", "--quiet", "--no-ext-diff", "--no-textconv", "HEAD", "--")):
            result = subprocess.run([*git, *args], cwd=root, env=env, timeout=60,
                                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            require(result.returncode == 0, "tracked checkout differs from HEAD or cannot be verified")


def require_clean(root: Path = ROOT, *, downloaded: bool = False, staged: bool = False,
                  built: str | None = None) -> None:
    status = subprocess.check_output(["git", "--no-optional-locks", "status", "--porcelain", "-z",
                                      "--untracked-files=all"], cwd=root, stderr=subprocess.DEVNULL)
    if built is not None:
        # A clean status here would mean the candidate is already tracked
        # or hidden by ignore rules. Only the new archive may be present.
        require(status == f"?? package/{built}\0".encode(), "expected only a new untracked archive after build")
    else:
        # Only allow untracked directories after their exact inventory checks.
        allowed = (b"?? inputs/", b"?? dist/") if staged else (b"?? inputs/",)
        for entry in status.split(b"\0"):
            if entry:
                require(downloaded and entry.startswith(allowed), "candidate checkout is not clean")
    check_tracked(root)


def audit_inputs(root: Path = ROOT) -> None:
    """Run before pip or YAML parsing, without requiring the other matrix jobs' sources."""
    require_clean(root)
    seen = source_graph(root, checkout_files(root), AUDIT_INPUTS)
    print(f"Clean audit checkout: {len(seen)} tracked source inputs verified.")


def source_closure(root: Path = ROOT, *, suite: str | None = None, downloaded: bool = False,
                   staged: bool = False) -> None:
    # Only the independent matrix legs use the narrower audit. Admission and
    # publication always walk the union, including the reviewed publisher.
    required = REQUIRED if suite is None else RUNTIME | SUITE_INPUTS[suite]
    require_clean(root, downloaded=downloaded, staged=staged)
    files = checkout_files(root)
    for directory in ("inputs", "dist"):
        require(not any(name == directory or name.startswith(directory + "/") for name in files),
                f"{directory} must not be tracked in the checkout")
    problems = []
    if suite in (None, "full"):
        required = required | release_test_imports(root, files, problems=problems)
    missing = sorted(required - files)
    if missing:
        problems.append("missing tracked sources: " + ", ".join(missing))
    if ".github/workflows/release.yml" in files:
        problems.append("retired release workflow still present")
    try:
        seen = source_graph(root, files, required & files)
    except GateError as error:
        problems.append(str(error))
    require(not problems, "; ".join(problems))
    for name in ("inputs", "package", "dist", "evidence.json"):
        if (downloaded and name == "inputs") or (staged and name == "dist"):
            continue  # validate_downloads and asset_digest checked these inventories.
        require(not (root / name).exists() and not (root / name).is_symlink(), f"pre-existing staging path: {name}")
    if suite is None:
        subprocess.run(["bash", "-n", PUBLISH], check=True, cwd=root)
    print(f"Clean candidate checkout ({suite or 'all'}): {len(seen)} tracked source inputs verified.")
