#!/usr/bin/env python3
"""Run the offline notices and SBOM CLIs with real and isolated Cargo inputs."""

from collections import Counter
import hashlib
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
import tempfile
import tomllib


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
CACHE = Path(os.environ.get("CARGO_HOME") or Path.home() / ".cargo").absolute() / "registry/cache"
REGISTRY = "registry+https://github.com/rust-lang/crates.io-index"
SPARSE = "index.crates.io-1949cf8c6b5b557f"
LEGACY = "github.com-1ecc6299db9ec823"
V1, V2 = "1.0.0", "2.0.0-rc.1+build.2"


def check(condition, message):
    if not condition:
        raise AssertionError(message)


def run(home, *args, code=0, seed=1, inventory=False):
    tool = HERE.parent / "release_sbom/sbom.py" if inventory else HERE / "notices.py"
    result = subprocess.run(
        [sys.executable, "-B", "-S", tool, *args], cwd=home, capture_output=True, timeout=90,
        env={"HOME": str(home), "PASEO_HOME": str(home), "CARGO_NET_OFFLINE": "true",
             "PYTHONHASHSEED": str(seed)},
    )
    for marker in (str(ROOT), str(CACHE), str(home), "PRIVATE_FIXTURE", "://", "Traceback"):
        check(marker.encode() not in result.stdout + result.stderr, "unsafe CLI output")
    check(result.returncode == code, f"{tool.name}: expected exit {code}, got {result.returncode}")
    if code == 2:
        check(not result.stdout and b"error:" in result.stderr, "unclean input failure")
        return
    check(not result.stderr, "unexpected CLI diagnostics")
    if not inventory:
        validate(json.loads(result.stdout), code)
    return result.stdout


def validate(doc, code):
    check(doc["format"] == "rp-7y-notices-v1" and doc["scope"] == "cargo-lock"
          and doc["packaged_contents"] is None, "wrong inventory scope")
    index = [p["id"] for p in doc["index"]]
    gaps = [p["id"] for p in doc["gaps"]]
    members = doc["workspace"]
    for ids in (members, index, gaps):
        check(ids == sorted(set(ids)), "duplicate or unordered identities")
    check(set(gaps) <= set(index) and not set(members).intersection(index), "invalid partition")
    check(doc["counts"] == {"locked": len(index) + len(members), "workspace": len(members),
                             "dependencies": len(index), "covered": len(index) - len(gaps),
                             "gaps": len(gaps)}, "wrong coverage totals")
    check(doc["complete"] is (not gaps) and code == int(bool(gaps)), "wrong completion status")
    for gap in doc["gaps"]:
        check(gap["reasons"] and gap["reasons"] == sorted(set(gap["reasons"])), "invalid reasons")
    for row in doc["index"]:
        names = [entry["file"] for entry in row["files"]]
        check(names == sorted(set(names)), "duplicate or unordered evidence")
        if row["id"] not in gaps:
            check(row["license"] and any(f["kind"] == "license" for f in row["files"]),
                  "claimed coverage without a declaration and license text")


def verify_checkout(home):
    saved = home / "inventory.json"
    saved.write_bytes(run(home, "inventory", ROOT, inventory=True))
    raw = run(home, "--cache", CACHE, code=1)  # the lock includes a path with no source fingerprint
    check(raw == run(home, "--root", ROOT, "--cache", CACHE, "--sbom", saved, code=1, seed=42),
          "real report differs across processes or saved vs live SBOM")
    doc = json.loads(raw)
    sbom = json.loads(saved.read_bytes())["packages"]
    expected = {p["id"]: p for p in sbom if p["source"] != "workspace"}
    check(doc["workspace"] == [p["id"] for p in sbom if p["source"] == "workspace"], "lost member")
    check([p["id"] for p in doc["index"]] == sorted(expected), "lost dependency")
    locked = tomllib.loads((ROOT / "Cargo.lock").read_text())["package"]
    coordinates = Counter((p["name"], p["version"], hashlib.sha256(p["source"].encode()).hexdigest()
                           if "source" in p else None, p.get("checksum")) for p in locked)
    check(coordinates == Counter((p["name"], p["version"], p["source_sha256"], p["checksum"]) for p in sbom),
          "lock and SBOM disagree on coordinates or checksums")
    gaps = {g["id"]: g["reasons"] for g in doc["gaps"]}
    verified = 0
    for row in doc["index"]:
        pkg = expected[row["id"]]
        check(all(row[k] == v for k, v in pkg.items() if k != "dependencies"), "SBOM mismatch")
        reasons = gaps.get(row["id"], [])
        if pkg["source_sha256"] != hashlib.sha256(REGISTRY.encode()).hexdigest():
            check(reasons == ["unsupported_source"] and not row["files"], "unverified source accepted")
            continue
        stem = f"{row['name']}-{row['version']}"
        # Independently read the actual locked bytes, not the host's extracted source tree.
        paths = [CACHE / bucket / (stem + ".crate")
                 for bucket in (SPARSE, LEGACY, "index.crates.io-6f17d22bba15001f")]
        if reasons == ["missing_archive"]:
            check(not any(p.is_file() for p in paths), "overlooked a cached dependency")
            continue
        if not row["files"] and "missing_license_text" not in reasons:
            continue  # rejected before evidence collection, e.g. a duplicate
        path, = [p for p in paths if p.is_file()]
        data = path.read_bytes()
        check(hashlib.sha256(data).hexdigest() == pkg["checksum"], "real archive checksum mismatch")
        wanted = {stem + "/" + f["file"]: f for f in row["files"]}
        with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as archive:
            for member in archive:
                if member.name in wanted:
                    file = wanted.pop(member.name)
                    content = archive.extractfile(member).read()
                    check(len(content) == file["bytes"] and hashlib.sha256(content).hexdigest() == file["sha256"],
                          "wrong evidence digest or byte count")
                    verified += 1
                elif member.name == stem + "/Cargo.toml":
                    manifest = tomllib.loads(archive.extractfile(member).read().decode())["package"]
                    check(all(manifest[k] == row[k] for k in ("name", "version")), "wrong real package")
                    if row["license"] is not None:
                        check(manifest.get("license") == row["license"], "wrong real declaration")
                    else:
                        check(set(reasons) & {"unknown_license", "missing_license"}, "lost declaration")
        check(not wanted, "evidence absent from real crate")
    check(verified and doc["counts"]["covered"], "no real cached dependency verified")
    reasons = Counter(reason for g in gaps.values() for reason in g)
    print(f"OK real: {len(locked)} locked, {len(expected)} dependencies, {doc['counts']['covered']} covered, "
          f"{verified} file digests verified; gaps: {dict(sorted(reasons.items()))}")


def crate(version, declaration='license = "MIT"', files=(("LICENSE", b"Example terms"),),
          name="twin", manifest_version=None):
    manifest = f'[package]\nname="{name}"\nversion="{manifest_version or version}"\n{declaration}\n'
    data = io.BytesIO()
    with tarfile.open(fileobj=data, mode="w:gz") as archive:
        for filename, content in [("Cargo.toml", manifest.encode()), *files]:
            info = tarfile.TarInfo(f"twin-{version}/{filename}")
            if content is None:
                info.type = tarfile.SYMTYPE
                info.linkname = "../PRIVATE_FIXTURE"
                archive.addfile(info)
            else:
                info.size = len(content)
                archive.addfile(info, io.BytesIO(content))
    return data.getvalue()


def locked(version, data, source=REGISTRY):
    text = f'[[package]]\nname="twin"\nversion="{version}"\nsource="{source}"\n'
    if data is not None:
        text += f'checksum="{hashlib.sha256(data).hexdigest()}"\n'
    return text


def verify_twins(home):
    root = home / "fixture"
    root.mkdir()
    (root / "Cargo.toml").write_text('[workspace]\n[package]\nname="app"\nversion="1.0.0"\n')
    lock = root / "Cargo.lock"
    app = ('version=4\n[[package]]\nname="app"\nversion="1.0.0"\n'
           f'dependencies=["twin {V1} ({REGISTRY})", "twin {V2} ({REGISTRY})"]\n')
    cache = home / ".cargo/registry/cache"
    directory = cache / SPARSE
    directory.mkdir(parents=True)
    first = crate(V1, files=[("NOTICE", b"credit"), ("LICENSE-MIT", b"old terms")])
    second = crate(V2, 'license="Apache-2.0 OR MIT"\nlicense-file="legal/terms.txt"',
                   [("legal/terms.txt", b"new terms"), ("COPYING", b"old terms")])
    (directory / f"twin-{V1}.crate").write_bytes(first)
    path = directory / f"twin-{V2}.crate"
    path.write_bytes(second)
    base = app + locked(V1, first)
    pair = base + locked(V2, second)
    lock.write_text(pair)
    raw = run(home, "--root", root)
    one, two = json.loads(raw)["index"]
    check((one["version"], two["version"]) == (V1, V2) and one["license"] == "MIT"
          and two["license"] == "Apache-2.0 OR MIT" and two["license_file"] == "legal/terms.txt",
          "merged or substituted versions")
    check([f["kind"] for f in one["files"]] == ["license", "notice"]
          and one["files"][0]["sha256"] == two["files"][0]["sha256"]
          and two["files"][1]["sha256"] == hashlib.sha256(b"new terms").hexdigest(),
          "lost shared or version-specific evidence")
    mirror = home / "mirror"
    shutil.copytree(root, mirror)
    (mirror / "Cargo.lock").write_text(app + locked(V2, second) + locked(V1, first))
    copied = home / "other-cache"
    shutil.copytree(cache, copied)
    check(raw == run(home, "--root", mirror, "--cache", copied, seed=19),
          "report depends on absolute path, hash seed or lock order")

    def gap(*reasons):
        doc = json.loads(run(home, "--root", root, code=1))
        check(doc["index"][0] == one and doc["gaps"] == [{"id": two["id"], "reasons": sorted(reasons)}],
              f"expected only v2 to report {reasons}")
        return doc["index"][1]

    other = cache / "other-registry" / path.name
    other.parent.mkdir()
    path.rename(other)
    gap("missing_archive")  # same name and bytes in a different source do not count
    path.symlink_to(other)
    gap("unsafe_cache")
    path.unlink()
    path.write_bytes(first)
    gap("checksum_mismatch")
    path.write_bytes(second)
    duplicate = cache / LEGACY / path.name
    duplicate.parent.mkdir()
    duplicate.write_bytes(second)
    gap("duplicate_archive")
    duplicate.unlink()
    lock.write_text(base + locked(V2, None))
    gap("missing_checksum")
    lock.write_text(pair + locked(V2, second, "registry+https://PRIVATE_FIXTURE.invalid/index"))
    doc = json.loads(run(home, "--root", root, code=1))
    foreign, = [p for p in doc["index"] if p["source_sha256"] != two["source_sha256"]]
    check(two in doc["index"] and not foreign["files"] and doc["gaps"] == [
        {"id": foreign["id"], "reasons": ["unsupported_source"]}], "wrong source accepted")

    cases = [
        (first, ["archive_root_mismatch"]),
        (crate(V2, name="other"), ["manifest_mismatch"]),
        (crate(V2, manifest_version=V1), ["manifest_mismatch"]),
        (crate(V2, files=[("LICENSE", b"a"), ("LICENSE", b"b")]), ["duplicate_member"]),
        (crate(V2, files=[("NOTICE", b"attribution")]), ["missing_license_text"]),
        (crate(V2, files=[("LICENSE", b" \n")]), ["invalid_text", "missing_license_text"]),
        (crate(V2, files=[("LICENSE", b"UNKNOWN")]), ["invalid_text", "missing_license_text"]),
        (crate(V2, files=[("LICENSE", None)]), ["unsafe_member"]),
        (crate(V2, ''), ["missing_license"]),
        (crate(V2, 'license="MIT OR PRIVATE_FIXTURE"'), ["unknown_license"]),
        (crate(V2, 'license="MIT"\nlicense-file="missing.txt"'), ["missing_license_file"]),
        (crate(V2, 'license="MIT"\nlicense-file="../PRIVATE_FIXTURE"'), ["unsafe_license_file"]),
        (b"not a crate", ["unreadable_archive"]),
    ]
    for data, reasons in cases:
        path.write_bytes(data)
        lock.write_text(base + locked(V2, data))  # valid checksum, bad evidence inside
        gap(*reasons)
    nested = crate(V2, files=[("lib/LICENSE", b"subcomponent"), ("lib/NOTICE", b"credit")])
    path.write_bytes(nested)
    lock.write_text(base + locked(V2, nested))
    row = gap("missing_license_text")
    check([f["kind"] for f in row["files"]] == ["nested_license", "nested_notice"],
          "bundled component evidence not distinguished from parent")
    print("OK isolated: reproducible twin versions, mixed sources, cache gaps, duplicates and invalid evidence")

    lock.write_text(pair)
    path.write_bytes(second)
    saved = home / "fixture.json"
    inventory = run(home, "inventory", root, inventory=True)
    saved.write_bytes(inventory)
    args = ("--root", root, "--sbom", saved)
    check(run(home, *args) == raw, "valid SBOM rejected")
    lock.write_text(base + locked(V2, first))
    run(home, *args, code=2)
    lock.write_text(pair + locked(V2, second))
    run(home, "--root", root, code=2)
    lock.write_text(pair)
    bad = json.loads(inventory)
    bad["packages"].append(bad["packages"][-1])
    saved.write_text(json.dumps(bad))
    run(home, *args, code=2)
    saved.write_bytes(b'{"format":"PRIVATE_FIXTURE",' + inventory[1:])
    run(home, *args, code=2)
    run(home, "--PRIVATE_FIXTURE", code=2)
    print("OK invalid inputs: stale/duplicate SBOM, duplicated lock and sanitized diagnostics")


def main():
    with tempfile.TemporaryDirectory(prefix="rp-7y-") as tmp:
        home = Path(tmp)
        verify_checkout(home)
        verify_twins(home)


if __name__ == "__main__":
    main()
