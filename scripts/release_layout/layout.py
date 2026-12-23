"""Reconcile the offline packager's output with the CLI installation layout."""
from __future__ import annotations

from pathlib import Path
import shutil
import stat
import sys
import tarfile

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts/release"))
import cross_build

pipeline = cross_build.pipeline
MANIFEST = "release-manifest.json"
SUMS = "SHA256SUMS"
MODES = {"rust-paseo": 0o755, "BUILD.txt": 0o644, "LICENSE": 0o644, "NOTICE": 0o644}
COMMON = ("LICENSE", "NOTICE")


class LayoutError(ValueError):
    """A specific installation or checksum entry did not match its contract."""


def check_sums(path: Path, expected: dict[str, str]) -> None:
    """Reconcile by filename, without letting duplicate rows collapse into a dict."""
    seen = set()
    for number, line in enumerate(path.read_text(encoding="ascii").splitlines(), 1):
        digest, separator, name = line.partition("  ")
        if not separator or not name:
            raise LayoutError(f"{SUMS}:{number}: malformed row")
        if name in seen:
            raise LayoutError(f"{SUMS}: {name}: duplicate")
        if name not in expected:
            raise LayoutError(f"{SUMS}: {name}: unexpected archive")
        if digest != expected[name]:
            raise LayoutError(f"{SUMS}: {name}: SHA-256 mismatch")
        seen.add(name)
    for name in expected.keys() - seen:
        raise LayoutError(f"{SUMS}: {name}: missing")


def unpack(target: str, archive: Path, dest: Path, commit: str, binary_sha: str) -> dict:
    """Only materialize unique, regular, bounded files at the four exact paths."""
    dest.mkdir()
    files = {}
    with tarfile.open(archive, "r|gz") as package:
        for member in package:
            name = member.name
            where = f"{target}: {name}"
            if name not in MODES:
                raise LayoutError(f"{where}: unexpected path")
            if name in files:
                raise LayoutError(f"{where}: duplicate")
            if member.type not in (tarfile.REGTYPE, tarfile.AREGTYPE):
                raise LayoutError(f"{where}: not a regular file")
            if member.mode != MODES[name]:
                raise LayoutError(f"{where}: mode {member.mode:04o}, expected {MODES[name]:04o}")
            if not 0 < member.size <= pipeline.deploy.LIMITS[name]:
                raise LayoutError(f"{where}: invalid size {member.size}")

            path = dest / name
            with package.extractfile(member) as source, path.open("xb") as output:
                shutil.copyfileobj(source, output, length=1024 * 1024)
            path.chmod(member.mode)
            meta = path.lstat()
            if (not stat.S_ISREG(meta.st_mode) or stat.S_IMODE(meta.st_mode) != member.mode
                    or meta.st_size != member.size):
                raise LayoutError(f"{where}: unpacked type, mode or size mismatch")
            files[name] = {"type": "file", "mode": f"{member.mode:04o}",
                           "size": meta.st_size, "sha256": pipeline.sha256(path)}

    for name in MODES.keys() - files.keys():
        raise LayoutError(f"{target}: {name}: missing")
    if files["rust-paseo"]["sha256"] != binary_sha:
        raise LayoutError(f"{target}: rust-paseo: differs from package input")
    # Use the installer's mapping as the oracle, not the packager's triple argument.
    _, triple = pipeline.deploy.TARGETS[target]
    build = f"Source commit: {commit}\nTarget: {triple}\n"
    if (dest / "BUILD.txt").read_bytes() != build.encode():
        raise LayoutError(f"{target}: BUILD.txt: commit or target mismatch")
    for name in COMMON:
        if (dest / name).read_bytes() != (ROOT / name).read_bytes():
            raise LayoutError(f"{target}: {name}: differs from common resource")
    return files


def reconcile(release: Path, work: Path, commit: str, inputs: dict[str, str]) -> dict:
    manifest, entries = pipeline.validate_release(release / MANIFEST)
    if manifest["version"] != 1 or manifest["source_commit"] != commit:
        raise LayoutError(f"{MANIFEST}: wrong format version or commit")
    targets = {item["target"]: item for item in entries}
    if targets.keys() != inputs.keys() or targets.keys() != {"aarch64", "x86_64"}:
        raise LayoutError(f"{MANIFEST}: expected both Linux targets")
    check_sums(release / SUMS, {item["archive"]: item["sha256"] for item in entries})

    report = {}
    for target, item in targets.items():
        machine, triple = pipeline.deploy.TARGETS[target]
        inspection = item["inspection"]
        if (item["archive"] != f"rust-paseo-{target}.tar.gz" or item["binary"] != "rust-paseo"
                or item["triple"] != triple or inspection["elf_machine"] != machine):
            raise LayoutError(f"{MANIFEST}: {target}: package identity mismatch")
        files = unpack(target, item["path"], work / target, commit, inputs[target])
        if inspection["binary_sha256"] != files["rust-paseo"]["sha256"]:
            raise LayoutError(f"{target}: rust-paseo: differs from preflight")
        report[target] = {"archive": item["archive"], "sha256": item["sha256"],
                          "triple": triple, "elf_machine": machine, "files": files}
    for name in COMMON:
        if report["aarch64"]["files"][name] != report["x86_64"]["files"][name]:
            raise LayoutError(f"{name}: common resource differs between targets")
    return {"manifest_version": manifest["version"], "test_commit": commit,
            "checksums": SUMS, "common": COMMON, "target_specific": ["rust-paseo", "BUILD.txt"],
            "targets": report}
