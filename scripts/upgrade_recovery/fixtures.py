"""Local ELF fixtures and independent checks of interrupted deployment roots."""

from dataclasses import dataclass
import hashlib
import io
import json
import os
from pathlib import Path
import platform
import subprocess
import tarfile

from release import deploy


@dataclass(frozen=True)
class Package:
    archive: Path
    checksum: str
    commit: str
    members: dict[str, bytes]

    @property
    def directory(self):
        return f"{self.commit}-{self.checksum}"

    def install(self, d):
        d.install(self.archive, self.checksum, self.commit, service=None)


def package(home, tag):
    source = f"""#include <stdio.h>
#include <string.h>
int main(int n, char **args) {{
    if (n != 2) return 2;
    if (!strcmp(args[1], "--version")) puts("rust-paseo {tag}");
    else if (!strcmp(args[1], "--help")) puts("Usage: rust-paseo --version");
    else return 2;
    return 0;
}}
"""
    elf = home / tag
    subprocess.run(["cc", "-x", "c", "-o", elf, "-"], input=source, text=True,
                   cwd=home, check=True, timeout=30)
    target = deploy.TARGETS[platform.machine()][1]
    commit = tag.lower() * 40
    members = {
        deploy.BINARY: elf.read_bytes(),
        "BUILD.txt": f"Source commit: {commit}\nTarget: {target}\n".encode(),
        "LICENSE": b"Test fixture only\n",
        "NOTICE": b"Offline deployment drill\n",
    }
    archive = home / f"{tag}.tar.gz"
    with tarfile.open(archive, "w:gz") as tar:
        for name, data in members.items():
            member = tarfile.TarInfo(name)
            member.size = len(data)
            member.mode = 0o755 if name == deploy.BINARY else 0o644
            tar.addfile(member, io.BytesIO(data))
    return Package(archive, hashlib.sha256(archive.read_bytes()).hexdigest(), commit, members)


def equal(actual, expected, what):
    if actual != expected:
        raise AssertionError(f"{what}: expected {expected!r}, got {actual!r}")


def check_state(d, packages, pair, versions, last, *, linked=True):
    """Pair order: current, previous. Live versions must always be complete."""
    if linked:
        equal(os.readlink(d.current), "entry", "current link")
    else:
        equal(os.path.lexists(d.current), False, "unexpected current link")
    for directory in (d.entry, d.versions):
        equal(directory.is_dir() and not directory.is_symlink(), True, directory.name)
    equal(sorted(p.name for p in d.versions.iterdir()),
          sorted(packages[t].directory for t in versions), "version set")
    for tag in versions:
        pkg = packages[tag]
        version = d.versions / pkg.directory
        equal(version.is_dir() and not version.is_symlink(), True, f"version {tag}")
        names = {p.name for p in version.iterdir()}
        equal(names, set(pkg.members), f"members {tag}")
        for name in names:
            path = version / name
            equal(path.is_file() and not path.is_symlink(), True, name)
            equal(deploy.digest(path), hashlib.sha256(pkg.members[name]).hexdigest(),
                  f"{tag}/{name} SHA256")
    for path, tag in zip((d.binary, d.previous), pair, strict=True):
        if tag == "-":
            equal(os.path.lexists(path), False, path.name)
            if path == d.binary:
                equal(os.path.lexists(d.entry / deploy.BINARY), False, "unpublished entry")
            continue
        equal(path.is_symlink(), False, path.name)
        equal(path.samefile(d.versions / packages[tag].directory / deploy.BINARY), True,
              f"hard link {path.name} to {tag}")
        result = subprocess.run([path, "--version"], check=True, capture_output=True,
                                cwd=d.root, timeout=5, text=True)
        equal(result.stdout, f"rust-paseo {tag}\n", path.name)
    events = [json.loads(line) for line in (d.root / "deploy.jsonl").read_text().splitlines()]
    equal(events[-1]["action"], last, "last audit action")
    equal(all(e.get("service") is None for e in events), True, "offline deployment")


def leftovers(d):
    """Record orphan names and inodes, not just versions visible to prune()."""
    managed = {d.current, d.previous, d.versions, d.entry, d.entry / deploy.BINARY,
               d.root / ".deploy.lock", d.root / "deploy.jsonl"}
    return {p.relative_to(d.root).as_posix(): p.lstat().st_ino
            for p in set(d.root.iterdir()) | set(d.entry.iterdir()) if p not in managed}
