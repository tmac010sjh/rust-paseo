#!/usr/bin/env python3
"""Compare Linux release archives to explicit per-target runtime library baselines."""
from __future__ import annotations

import argparse
import gzip
import json
import os
from pathlib import Path
import re
import shutil
import stat
import struct
import subprocess
import sys
import tarfile
import tempfile
import zlib

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "release"))
import pipeline

VERSION = re.compile(r"[0-9]+(?:\.[0-9]+)+")
SONAME = re.compile(r"[A-Za-z0-9_+.-]+")
TRIPLES = {spec["triple"]: arch for arch, spec in pipeline.TARGETS.items()}


def version_key(value: str) -> tuple[int, ...]:
    parts = [int(part) for part in value.split(".")]
    while parts and parts[-1] == 0:
        parts.pop()
    return tuple(parts)


def unique_object(pairs: list) -> dict:
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate baseline key: {key}")
        result[key] = value
    return result


def read_baseline(path: Path) -> dict:
    data = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique_object)
    if not isinstance(data, dict) or data.keys() - pipeline.TARGETS.keys():
        raise ValueError("expected baseline keyed by aarch64 or x86_64")
    for arch, entry in data.items():
        if not isinstance(entry, dict) or set(entry) != {"max_glibc", "allowed_needed", "interpreter"}:
            raise ValueError(f"{arch}: expected max_glibc, allowed_needed and interpreter")
        maximum, allowed, loader = entry["max_glibc"], entry["allowed_needed"], entry["interpreter"]
        if not isinstance(maximum, str) or not VERSION.fullmatch(maximum):
            raise ValueError(f"{arch}: invalid max_glibc")
        if not isinstance(allowed, list) or not all(isinstance(s, str) and SONAME.fullmatch(s) for s in allowed):
            raise ValueError(f"{arch}: expected allowed_needed array of SONAMEs")
        if not isinstance(loader, str) or not loader.startswith("/") or "\x00" in loader:
            raise ValueError(f"{arch}: expected absolute interpreter path")
    return data


def unpack(path: Path, binary: Path) -> dict:
    """Hash the same gzip stream we inspect. Never materialize a tar path or mode."""
    if not stat.S_ISREG(path.lstat().st_mode):
        raise ValueError("archive must be a regular file")
    seen = set()
    with path.open("rb") as raw:
        tap = pipeline._HashTap(raw)
        with gzip.GzipFile(fileobj=tap, mode="rb") as gz, tarfile.open(fileobj=gz, mode="r|") as tar:
            for member in tar:
                name = member.name
                if name not in pipeline.RELEASE_MEMBERS or name in seen:
                    raise ValueError("unexpected or duplicate archive member")
                seen.add(name)
                limit = pipeline.MAX_BINARY_SIZE if name == pipeline.BINARY else (
                    4096 if name == "BUILD.txt" else 1024 * 1024)
                if (member.type not in (tarfile.REGTYPE, tarfile.AREGTYPE) or member.issparse()
                        or not 0 < member.size <= limit):
                    raise ValueError(f"{name}: invalid member type or size")
                with tar.extractfile(member) as stream:
                    if name == pipeline.BINARY:
                        if not member.mode & 0o111:
                            raise ValueError("missing executable mode on archive binary")
                        with binary.open("xb") as output:
                            shutil.copyfileobj(stream, output, length=1024 * 1024)
                        if binary.stat().st_size != member.size:
                            raise ValueError("truncated binary")
                    elif name == "BUILD.txt":
                        build = stream.read().decode("utf-8")
                    else:
                        stream.read()
                if seen == pipeline.RELEASE_MEMBERS:
                    # Read past end blocks too, so a hidden fifth member or bad gzip CRC fails.
                    tail = tar.fileobj.read(1024 * 1024)
                    if len(tail) < (-member.size) % 512 + 1024 or len(tail) == 1024 * 1024 or any(tail):
                        raise ValueError("unexpected data or invalid tar padding")
                    break
            else:
                raise ValueError("missing release members: " + ", ".join(sorted(pipeline.RELEASE_MEMBERS - seen)))
    meta = re.fullmatch(r"Source commit: ([a-f0-9]{40})\nTarget: (\S+)(?:\nRef: [^\n]+)?\n?", build)
    if not meta or meta[2] not in TRIPLES:
        raise ValueError("invalid BUILD.txt commit or target triple")
    return {"archive": str(path), "archive_sha256": tap.digest.hexdigest(),
            "source_commit": meta[1], "triple": meta[2], "binary_sha256": pipeline.sha256(binary)}


def version_needs(output: str, needed: list[str]) -> dict[str, list[str]]:
    """Only .gnu.version_r records are requirements, not definitions or symbol annotations."""
    sections = re.findall(r"^Version needs section .* contains (\d+) entr(?:y|ies):\n((?:[^\n]+\n?)+)",
                          output, re.MULTILINE)
    counts = re.findall(r"\(VERNEEDNUM\)\s+(\d+)", output)
    if len(sections) != 1 or counts != [sections[0][0]] or "(VERNEED)" not in output:
        raise ValueError("missing or inconsistent ELF version needs section")
    count, body = sections[0]
    requirements = {}
    remaining = 0
    for line in body.splitlines():
        if line.lstrip().startswith("Addr:"):
            continue
        record = re.fullmatch(r"\s*(?:0x)?[0-9a-f]+:\s*Version: 1\s+File: (\S+)\s+Cnt: (\d+)\s*", line)
        if record and not remaining:
            library, remaining = record[1], int(record[2])
            if not remaining or library not in needed or library in requirements:
                raise ValueError("invalid library in ELF version needs")
            requirements[library] = []
            continue
        name = re.fullmatch(r"\s*(?:0x)?[0-9a-f]+:\s*Name: (\S+)\s+Flags: .*Version: \d+\s*", line)
        if not name or not remaining:
            raise ValueError("unexpected ELF version needs record")
        requirements[library].append(name[1])
        remaining -= 1
    if remaining or len(requirements) != int(count):
        raise ValueError("truncated ELF version needs records")
    return requirements


def inspect_elf(binary: Path, report: dict) -> None:
    with binary.open("rb") as stream:
        header = stream.read(64)
    if len(header) != 64 or header[:7] != b"\x7fELF\x02\x01\x01":
        raise ValueError("expected little-endian ELF64")
    kind, machine = struct.unpack_from("<HH", header, 16)
    report["elf_machine"] = machine
    if kind not in (2, 3) or machine != pipeline.TARGETS[TRIPLES[report["triple"]]]["machine"]:
        raise ValueError("ELF type or machine does not match BUILD.txt target")

    result = subprocess.run(
        ["readelf", "-W", "-wN", "-l", "-d", "-V", binary], stdin=subprocess.DEVNULL,
        env={"LC_ALL": "C", "PATH": os.environ.get("PATH", os.defpath), "DEBUGINFOD_URLS": ""},
        capture_output=True, encoding="ascii", timeout=30)
    if result.returncode or result.stderr:
        raise ValueError(f"readelf failed or warned ({result.returncode}): {result.stderr.strip()[:500]}")
    output = result.stdout
    loaders = re.findall(r"^\s*\[Requesting program interpreter: (/[^\]\n]+)\]$", output, re.MULTILINE)
    needed = re.findall(r"^\s*0x[0-9a-f]+\s+\(NEEDED\)\s+Shared library: \[([^\]\n]+)\]$", output, re.MULTILINE)
    if len(loaders) != 1:
        raise ValueError("missing or ambiguous PT_INTERP")
    report["interpreter"] = loaders[0]
    if not needed or len(needed) != output.count("(NEEDED)") or not all(map(SONAME.fullmatch, needed)):
        raise ValueError("missing or invalid DT_NEEDED")
    report["needed"] = needed
    requirements = version_needs(output, needed)
    report["version_needs"] = requirements
    glibc = {name for names in requirements.values() for name in names if name.startswith("GLIBC_")}
    versions = sorted((name[6:] for name in glibc if VERSION.fullmatch(name[6:])),
                      key=lambda v: (version_key(v), v))
    report["glibc_versions"] = versions
    report["max_glibc"] = versions[-1] if versions else None
    unknown = sorted(name for name in glibc if not VERSION.fullmatch(name[6:]))
    if unknown:
        raise ValueError("uninterpreted GLIBC requirements: " + ", ".join(unknown))
    if not versions:
        raise ValueError("no numeric GLIBC requirements")


def compare(report: dict, baseline: dict) -> dict:
    maximum = version_key(baseline["max_glibc"])
    return {
        "glibc_above_max": [v for v in report["glibc_versions"] if version_key(v) > maximum],
        "unexpected_needed": sorted(set(report["needed"]) - set(baseline["allowed_needed"])),
        "interpreter": None if report["interpreter"] == baseline["interpreter"] else {
            "expected": baseline["interpreter"], "actual": report["interpreter"]},
    }


def check(archives: list[Path], baseline: Path | None) -> tuple[dict, int]:
    targets = {arch: {"status": "untested"} for arch in pipeline.TARGETS}
    errors = []
    try:
        policies = read_baseline(baseline) if baseline else {}
    except (OSError, ValueError, RecursionError) as exc:
        errors.append(f"baseline {baseline}: {exc}")
        policies = {}
    for archive in archives:
        try:
            with tempfile.TemporaryDirectory(prefix="release-abi-") as scratch:
                binary = Path(scratch) / "payload"
                report = unpack(archive, binary)
                arch = TRIPLES[report["triple"]]
                if targets[arch]["status"] != "untested":
                    targets[arch] = {"status": "incomplete", "reason": "duplicate target"}
                    raise ValueError(f"duplicate archive for {arch}")
                policy = policies.get(arch)
                targets[arch] = report
                report.update(status="incomplete", baseline=policy, diff=None)
                try:
                    inspect_elf(binary, report)
                    if policy is None:
                        raise ValueError(f"missing baseline for {arch}")
                    report["diff"] = compare(report, policy)
                    report["status"] = "incompatible" if any(report["diff"].values()) else "pass"
                except (OSError, ValueError, subprocess.TimeoutExpired) as exc:
                    report["reason"] = str(exc)
        except (OSError, ValueError, EOFError, zlib.error, tarfile.TarError) as exc:
            errors.append(f"{archive}: {exc}")
    statuses = {target["status"] for target in targets.values()}
    code = 2 if errors or "incomplete" in statuses else int("incompatible" in statuses)
    return {"targets": targets, "errors": errors}, code


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path, help="JSON per architecture; omit for inventory only (exit 2)")
    parser.add_argument("archives", type=Path, nargs="+", help="local release tar.gz files, one per target")
    args = parser.parse_args()
    report, code = check(args.archives, args.baseline)
    print(json.dumps(report, sort_keys=True, indent=2))
    return code


if __name__ == "__main__":
    sys.exit(main())
