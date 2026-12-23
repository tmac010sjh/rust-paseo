#!/usr/bin/env python3
"""Check a trusted native CLI and a non-runnable layout fixture, entirely offline."""
from __future__ import annotations

import argparse
import io
import json
from pathlib import Path
import platform
import shutil
import struct
import subprocess
import sys
import tarfile
import tempfile

sys.dont_write_bytecode = True
import layout

HERE = Path(__file__).resolve().parent
COMMIT = "1234abcd" * 5  # Test identity, not the provenance of the supplied CLI.
pipeline = layout.pipeline


def fixture(machine: int) -> bytes:
    """ELF64 headers with a read-only load segment, no entry point or code."""
    header = struct.pack("<16sHHIQQQIHHHHHH", b"\x7fELF\x02\x01\x01", 2, machine, 1,
                         0, 64, 0, 0, 64, 56, 1, 0, 0, 0)
    return header + struct.pack("<IIQQQQQQ", 1, 4, 0, 0, 0, 120, 120, 4096)


def smoke(binary: Path, home: Path) -> dict:
    home.mkdir()
    env = {"HOME": str(home), "PASEO_HOME": str(home), "TMPDIR": str(home),
           "PATH": "/usr/bin:/bin", "PI_OFFLINE": "1", "LC_ALL": "C.UTF-8"}

    def run(flag: str) -> str:
        return subprocess.check_output([binary, "--home", home, flag], cwd=home, env=env,
                                       stdin=subprocess.DEVNULL, text=True, timeout=20).strip()

    expected = f"rust-paseo {layout.cross_build.project_version(layout.ROOT)}"
    version = run("--version")
    if version != expected:
        raise layout.LayoutError(f"--version: got {version!r}, expected {expected!r}")
    help_text = run("--help")
    if "Usage: rust-paseo" not in help_text or "--home" not in help_text:
        raise layout.LayoutError("--help: missing rust-paseo usage or --home")
    return {"--version": version, "--help": "Usage: rust-paseo and --home verified"}


def expect_failure(expected, check, *args):
    try:
        check(*args)
    except layout.LayoutError as exc:
        if str(exc) == expected:
            return expected
        raise AssertionError(f"expected {expected!r}, got {exc!r}") from exc
    raise AssertionError(f"accepted invalid sample: {expected}")


def negative_checks(work: Path, target: str, archive: Path, binary_sha: str, sums: Path) -> list[str]:
    # Only rewrite the small foreign fixture. Exercise the same member checker
    # directly, so a stale outer digest cannot masquerade as a layout failure.
    with tarfile.open(archive, "r:gz") as source:
        files = {m.name: (m, source.extractfile(m).read()) for m in source}
    binary, data = files["rust-paseo"]
    notice, text = files["NOTICE"]
    others = [files["BUILD.txt"], files["LICENSE"]]
    cases = [
        ("NOTICE: missing", [files["rust-paseo"], *others]),
        ("rust-paseo: mode 0750, expected 0755", [(binary.replace(mode=0o750), data), *others, files["NOTICE"]]),
        ("NOTICE: duplicate", [*files.values(), files["NOTICE"]]),
        ("docs/NOTICE: unexpected path", [*files.values(), (notice.replace(name="docs/NOTICE"), text)]),
        ("NOTICE: differs from common resource", [files["rust-paseo"], *others, (notice, b"!" * len(text))]),
    ]
    link = tarfile.TarInfo("NOTICE")
    link.type, link.linkname = tarfile.SYMTYPE, "LICENSE"
    cases.append(("NOTICE: not a regular file", [files["rust-paseo"], *others, (link, b"")]))
    failures = []
    broken = work / "broken.tar.gz"
    for index, (reason, members) in enumerate(cases):
        with tarfile.open(broken, "w:gz") as output:
            for info, payload in members:
                output.addfile(info, io.BytesIO(payload))
        failures.append(expect_failure(f"{target}: {reason}", layout.unpack, target, broken,
                                       work / f"bad-{index}", COMMIT, binary_sha))

    rows = sums.read_text(encoding="ascii").splitlines()
    expected = {name: digest for digest, name in (line.split() for line in rows)}
    name = archive.name
    other = next(line for line in rows if not line.endswith(name))
    bad_sums = work / "bad-sums"
    for reason, lines in [("missing", [other]), ("duplicate", [*rows, f"{expected[name]}  {name}"]),
                          ("SHA-256 mismatch", [other, f"{'0' * 64}  {name}"])]:
        bad_sums.write_text("\n".join(lines) + "\n", encoding="ascii")
        failures.append(expect_failure(f"{layout.SUMS}: {name}: {reason}",
                                       layout.check_sums, bad_sums, expected))
    return failures


def verify(cli: Path, work: Path) -> dict:
    native = platform.machine()
    if native not in ("aarch64", "x86_64"):
        raise layout.LayoutError(f"unsupported native machine: {native}")
    foreign, = pipeline.REQUIRED_TARGETS - {native}
    sources = {native: work / "native-cli", foreign: work / "layout-only"}
    # Snapshot once: a queued build may replace the shared debug executable.
    shutil.copyfile(cli, sources[native])
    sources[foreign].write_bytes(fixture(pipeline.TARGETS[foreign]["machine"]))
    inputs = {target: pipeline.sha256(source) for target, source in sources.items()}
    release = work / "release"
    archives = {}
    for target, source in sources.items():
        archives[target] = release / f"rust-paseo-{target}.tar.gz"
        layout.cross_build.make_archive(source, layout.ROOT, COMMIT, pipeline.TARGETS[target]["triple"],
                                        archives[target])
    layout.pipeline.make_manifest(COMMIT, archives, release / layout.MANIFEST)
    sums = release / layout.SUMS
    with sums.open("wb") as stream:
        subprocess.run(["sha256sum", *sorted(path.name for path in archives.values())], cwd=release,
                       env={"PATH": "/usr/bin:/bin", "LC_ALL": "C"}, stdout=stream, check=True, timeout=30)

    report = layout.reconcile(release, work, COMMIT, inputs)
    report["targets"][native]["native_smoke"] = smoke(work / native / "rust-paseo", work / "home")
    report["targets"][foreign]["fixture"] = "ELF layout only; not run, CLI version untested"
    report["rejected"] = negative_checks(work, foreign, archives[foreign], inputs[foreign], sums)
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cli", type=Path, help="trusted native rust-paseo executable")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(dir=HERE, prefix="verify-") as tmp:
        tempfile.tempdir = tmp  # Keep pipeline.py's own preflight workspaces here too.
        print(json.dumps(verify(args.cli, Path(tmp)), indent=2))


if __name__ == "__main__":
    main()
