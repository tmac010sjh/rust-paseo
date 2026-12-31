#!/usr/bin/env python3
"""Audit candidate-release wiring or enforce one stage of the same-package gate."""
from __future__ import annotations

import argparse
import ast
from contextlib import redirect_stdout
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tarfile
import tempfile

from evidence import (ARCHES, ROOT, SUITES, GateError, Run, asset_digest, build_record, check_report_file, checkout_sha,
                      dependencies, exact_dir, inspect_native, load_clock, load_validator, output_name, package,
                      qualification_inputs, read_preflight, read_record, record_bytes, require, require_native,
                      seal_native, stage_release, unique, validate_downloads, write_record)
from full_plan import freeze, native_index
from sources import WIRING_MODULES, audit_inputs, require_clean, source_closure
from wiring import GATE, load, source_steps, verify_layout


def wiring_plan(directory: Path) -> set[str]:
    # Count the declared methods before import. A unittest load_tests hook
    # can filter discovery, including the count returned by countTestCases().
    planned = set()
    for path in directory.glob("test_*.py"):
        tree = ast.parse(path.read_bytes(), filename=path.name)
        for cls in tree.body:
            if not isinstance(cls, ast.ClassDef):
                continue
            for node in cls.body:
                if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name.startswith("test_"):
                    name = f"{path.stem}.{cls.name}.{node.name}"
                    require(name not in planned, f"duplicate wiring declaration: {name}")
                    require(isinstance(node, ast.FunctionDef), f"expected synchronous wiring test: {name}")
                    planned.add(name)
    return planned


def verify_wiring_tests() -> None:
    directory = Path(__file__).resolve().parent
    planned = wiring_plan(directory)
    require(planned, "no wiring tests discovered")
    # Test discovery and module fixtures can terminate the interpreter with
    # status zero. Only a fresh result after teardown proves the run finished.
    with tempfile.TemporaryDirectory() as tmp:
        report = Path(tmp) / "wiring.json"
        result = subprocess.run([sys.executable, "-B", directory / "wiring.py", report])
        require(result.returncode == 0 and report.is_file(), "incomplete wiring tests: no successful final result")
        record = read_record(report)
    ids = record.get("passed")
    require(isinstance(ids, list) and all(isinstance(name, str) for name in ids),
            "incomplete wiring tests: invalid result")
    passed = set(ids)
    missing = WIRING_MODULES - {name.partition(".")[0] for name in passed}
    require(record == {"passed": sorted(planned)} and not missing,
            f"incomplete wiring tests: {len(passed & planned)}/{len(planned)} declared tests passed, "
            f"modules without passes={sorted(missing)}, "
            f"missing={sorted(planned - passed)}, unexpected={len(passed - planned)}")
    print(f"Wiring self-test passed ({len(passed)}/{len(planned)}). This is NOT release qualification.", flush=True)


def emit(key: str, digest: str) -> None:
    with Path(os.environ["GITHUB_OUTPUT"]).open("a", encoding="utf-8") as out:
        out.write(f"{output_name(key)}={digest}\n")


def write_asset_receipt(path: Path, digest: str) -> None:
    # Only a completed check can create this file. Bash command substitution
    # would discard NULs and trailing newlines from a stdout receipt.
    with path.open("xb") as stream:
        stream.write((digest + "\n").encode("ascii"))


def probe_load_validator() -> None:
    """Run the checkout and benchmark controls in a disposable interpreter."""
    report = Path(sys.argv[1])
    try:
        load_validator()
    except GateError as error:
        write_record(report, {"error": str(error)})
        raise SystemExit(1) from None
    write_record(report, {"ok": True})


def verify_sources(suite: str | None) -> None:
    if suite != "load":
        source_closure(suite=suite)
        return
    # A module can terminate Python without raising SystemExit. Neither its
    # stdout nor a zero exit proves the load controls actually finished.
    early = "load: public benchmark validator exited early"
    with tempfile.TemporaryDirectory() as tmp:
        report = Path(tmp) / "load.json"
        result = subprocess.run(
            [sys.executable, "-B", "-c", "from verify import probe_load_validator; probe_load_validator()", report],
            cwd=Path(__file__).resolve().parent, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        require(report.is_file(), early)
        record = read_record(report)
    if "error" in record:
        raise GateError(record["error"])
    require(result.returncode == 0 and record == {"ok": True}, early)


def verify_local_sources(doc: dict, sha: str) -> None:
    # Run both union checks independently. A zero exit without a fresh receipt
    # (for example, SystemExit during import) cannot stand in for completion.
    print(f"Checking candidate sources at {sha}", flush=True)
    checks = list(source_steps(doc))
    failed = []
    diagnostics = []
    with tempfile.TemporaryDirectory() as tmp:
        for label, command in checks:
            receipt = Path(tmp) / f"{label}.json"
            argv = command.removeprefix(GATE + " ").split()
            try:
                result = subprocess.run([sys.executable, "-B", __file__, *argv, "--source-result", receipt],
                                        cwd=ROOT, timeout=90, stdout=subprocess.DEVNULL,
                                        stderr=subprocess.PIPE, text=True, errors="replace")
                status = f"exit={result.returncode}"
                if result.returncode == 0:
                    expected = record_bytes({"sha": sha, "argv": argv})
                    if receipt.is_file() and not receipt.is_symlink() and receipt.read_bytes() == expected:
                        print(f"Source {label} {status} passed", flush=True)
                        continue
                    status += " incomplete or changed checkout"
                elif result.stderr and result.stderr not in diagnostics:
                    diagnostics.append(result.stderr)
            except (OSError, subprocess.TimeoutExpired) as error:
                status = type(error).__name__
            failed.append(label)
            print(f"Source {label} {status} failed", flush=True)
    for message in diagnostics:
        print(message, file=sys.stderr, end="")
    require(not failed, "source checks failed: " + ", ".join(failed))
    require_clean()
    require(checkout_sha() == sha, "checkout changed during source checks")
    print(f"Candidate source checks passed ({len(checks)}/{len(checks)}) at {sha}.", flush=True)


def qualify(args: argparse.Namespace, run: Run, pins: dict) -> None:
    received = load_clock() if args.suite == "load" and args.command == "check-report" else None
    raw = args.report
    directory, marker, receipt = qualification_inputs(args.arch, args.suite, raw, pins)
    # Neither command can rely on an earlier Actions step having run.
    # Include the clean checkout and this cell's tracked runtime inputs.
    verify_sources(args.suite)
    if args.command == "preflight":
        exact_dir(raw.parent, [])
        targets = inspect_native(directory, args.arch, run, pins)
        if args.suite == "full":
            receipt["plan"] = freeze(run.sha)
            native_index(receipt["plan"], targets)
            require_clean()
        if args.suite == "load":
            receipt["clock"] = load_clock()
        write_record(marker, receipt)
        return
    require_native(args.arch)
    plan, clock = read_preflight(marker, receipt)
    window = (clock, received) if received is not None else None
    digest = check_report_file(directory, args.arch, run, args.suite, raw, directory.parent / "evidence.json", pins,
                               load_window=window, full_plan=plan)
    emit(f"checks-{args.arch}-{args.suite}", digest)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.set_defaults(locked_yaml=False)
    commands = parser.add_subparsers(dest="command")
    for name in ("verify", "verify-source-steps", "verify-workflow", "verify-layout", "admit", "recheck"):
        command = commands.add_parser(name)
        if name.startswith("verify"):
            command.add_argument("--locked-yaml", action="store_true",
                                 help="require the pinned PyYAML from this virtual environment")
    commands.add_parser("check-assets").add_argument("--out", type=Path, required=True)
    source_commands = ("verify-audit-sources", "verify-clean-checkout", "verify-suite-sources")
    for name in source_commands:
        command = commands.add_parser(name)
        command.add_argument("--source-result", type=Path, help=argparse.SUPPRESS)
        if name == "verify-suite-sources":
            command.add_argument("--suite", choices=SUITES, required=True)
    for name in ("check-build", "build-digests", "seal", "preflight", "check-report"):
        command = commands.add_parser(name)
        command.add_argument("--arch", choices=ARCHES, required=True)
        if name in ("build-digests", "seal"):
            command.add_argument("--metadata", type=Path, required=True)
        if name == "seal":
            command.add_argument("--build-sha256", required=True)
        if name in ("preflight", "check-report"):
            command.add_argument("--suite", choices=SUITES, required=True)
            command.add_argument("--report", type=Path, required=True)
    args = parser.parse_args()
    stage = args.command or "verify"
    try:
        if stage.startswith("verify"):
            if stage in source_commands:
                sha = checkout_sha()
                if stage == "verify-audit-sources":
                    audit_inputs()
                else:
                    verify_sources(args.suite if stage == "verify-suite-sources" else None)
                require(checkout_sha() == sha, "checkout changed during source check")
                if args.source_result:
                    argv = [stage, "--suite", args.suite] if stage == "verify-suite-sources" else [stage]
                    write_record(args.source_result, {"sha": sha, "argv": argv})
                return 0
            sha = checkout_sha() if stage in ("verify", "verify-source-steps") else None
            doc = load(locked_yaml=args.locked_yaml)
            verify_layout(doc)
            print("Candidate workflow: two native builds, six independent checks, one gated publisher.", flush=True)
            if stage in ("verify", "verify-workflow"):
                verify_wiring_tests()
            if sha is not None:
                verify_local_sources(doc, sha)
            return 0

        require(Path.cwd() == ROOT, "execute from the candidate checkout root")
        run = Run.current(stage)
        if stage == "check-build":
            require_native(args.arch)
            require_clean()
            return 0
        if stage in ("build-digests", "seal"):
            require_clean(built=package(args.arch))
            if stage == "build-digests":
                record = build_record(ROOT / "package", args.arch, run, args.metadata)
                print(record["archive_sha256"], hashlib.sha256(record_bytes(record)).hexdigest())
            else:
                emit(f"package-{args.arch}", seal_native(ROOT / "package", args.arch, run, args.metadata,
                                                         args.build_sha256))
            return 0
        needs = json.loads(os.environ["GATE_NEEDS"], object_pairs_hook=unique)
        if stage in ("preflight", "check-report"):
            qualify(args, run, dependencies(needs, "build"))
        else:
            records, digest = validate_downloads(ROOT, run, needs, publish=stage != "admit")
            if stage == "check-assets":
                require(os.getenv("PUBLISH_STATE") == "enabled", "publication is not explicitly enabled")
                require("GH_TOKEN" not in os.environ, "asset verification must run without the publish token")
                assets = asset_digest(ROOT, records, digest)
                require(os.getenv("GATE_ASSETS") == assets,
                        "release files differ from the publish recheck")
                with redirect_stdout(sys.stderr):
                    source_closure(downloaded=True, staged=True)
                write_asset_receipt(args.out, assets)
                return 0
            # The earlier workflow step guards the empty checkout. Recheck all
            # sources here too, before creating dist or emitting an approval.
            source_closure(downloaded=True)
            assets = stage_release(ROOT, run, records, digest)
            if stage == "admit":
                emit("evidence", digest)
            else:
                emit("assets", assets)
    except (OSError, ValueError, KeyError, TypeError, ImportError, SyntaxError, tarfile.TarError,
            subprocess.SubprocessError) as error:
        parser.exit(1, f"Release blocked ({stage}): {type(error).__name__}: {error}\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
