#!/usr/bin/env python3
"""Exercise the real offline CLI against this checkout and isolated inputs."""

from collections import Counter
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import tomllib


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]


def check(condition, message):
    if not condition:
        raise AssertionError(message)


def run(home, *args, seed=1, error=None):
    proc = subprocess.run(
        [sys.executable, "-B", "-S", HERE / "sbom.py", *args],
        cwd=home, capture_output=True, timeout=20,
        env={"HOME": str(home), "PASEO_HOME": str(home), "CARGO_NET_OFFLINE": "true",
             "PYTHONHASHSEED": str(seed)},
    )
    output = proc.stdout + proc.stderr
    for marker in (str(ROOT), str(home), "/", "\\", "PRIVATE_FIXTURE", "Traceback"):
        check(marker.encode() not in output, "path, source, credential marker or traceback leaked")
    if error is not None:
        check(proc.returncode == 2 and not proc.stdout and error.encode() in proc.stderr,
              f"expected clean failure: {error}")
        return
    check(proc.returncode == 0 and not proc.stderr, f"{args[0]} failed")
    document = json.loads(proc.stdout)
    check(document["scope"] == "cargo-lock" and document["packaged_contents"] is None,
          "inventory must not claim to describe packaged contents")
    return proc.stdout


def copy_workspace(home):
    mirror = home / "checkout"
    mirror.mkdir()
    for name in ("Cargo.lock", "Cargo.toml"):
        shutil.copyfile(ROOT / name, mirror / name)
    workspace = tomllib.loads((mirror / "Cargo.toml").read_text())["workspace"]
    members = set()
    for path in workspace["members"]:
        relative = Path(path) / "Cargo.toml"
        check(not relative.is_absolute() and ".." not in relative.parts
              and (ROOT / relative).resolve().is_relative_to(ROOT), "unsafe member path")
        manifest = mirror / relative
        manifest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(ROOT / relative, manifest)
        package = tomllib.loads(manifest.read_text())["package"]
        version = package["version"]
        if version == {"workspace": True}:
            version = workspace["package"]["version"]
        members.add((package["name"], version))
    return mirror, members


def verify_checkout(home, mirror, members):
    raw = run(home, "inventory")
    check(raw == run(home, "inventory", ROOT, seed=2) == run(home, "inventory", mirror, seed=3),
          "inventory bytes differ across processes or workspace locations")
    baseline = home / "before.json"
    baseline.write_bytes(raw)
    empty = json.loads(run(home, "diff", baseline, mirror))
    check(all(empty[k] == [] for k in ("added", "removed", "changed", "version_changes")),
          "identical snapshots produced a diff")

    locked = tomllib.loads((ROOT / "Cargo.lock").read_text())["package"]
    rows = json.loads(raw)["packages"]
    # All name/version pairs are unique in this checkout. Same-version source
    # collisions are exercised separately below.
    actual = {(row["name"], row["version"]): row for row in rows}
    check(len(actual) == len(rows) == len(locked), "lost or duplicated packages")
    counts = Counter(p["name"] for p in locked)
    aliases = {}
    for package in locked:
        key = package["name"], package["version"]
        row = actual[key]
        source = package.get("source")
        kind = "registry" if source else "workspace" if key in members else "path"
        fingerprint = hashlib.sha256(source.encode()).hexdigest() if source else None
        check(row["source"] == kind and row["source_sha256"] == fingerprint, "wrong source")
        check(row["checksum"] == package.get("checksum"), "wrong lock checksum")
        aliases[" ".join(key)] = row["id"]
        if counts[key[0]] == 1:
            aliases[key[0]] = row["id"]
    edges = 0
    for package in locked:
        expected = sorted(aliases[ref] for ref in package.get("dependencies", []))
        row = actual[package["name"], package["version"]]
        check(row["dependencies"] == expected, "incorrect resolved lock edge")
        edges += len(expected)
    print(f"OK reproducible: {len(locked)} locked packages, {edges} edges, {len(members)} members, "
          f"{sum(n > 1 for n in counts.values())} multi-version names")
    return baseline, rows


def verify_replacement(home, mirror, baseline, rows):
    lock = mirror / "Cargo.lock"
    text = lock.read_text()
    versions = sorted(row["version"] for row in rows if row["name"] == "getrandom")
    check(len(versions) > 1, "expected parallel getrandom versions in Cargo.lock")
    old, new = versions[0], "999.0.0-verify.1"
    reference = f'"getrandom {old}"'
    check(reference in text, "expected an explicit versioned edge")
    replaced = text.replace(f'name = "getrandom"\nversion = "{old}"',
                            f'name = "getrandom"\nversion = "{new}"')
    lock.write_text(replaced.replace(reference, f'"getrandom {new}"'))
    after = home / "after.json"
    after.write_bytes(run(home, "inventory", mirror))
    raw = run(home, "diff", baseline, mirror)
    check(raw == run(home, "diff", ROOT, after, seed=4), "diff bytes depend on input mode")
    delta = json.loads(raw)
    check(delta["version_changes"] == [{"name": "getrandom", "before": versions,
                                        "after": sorted([*versions[1:], new])}],
          "version replacement lost coexisting versions")
    removed, = delta["removed"]
    added, = delta["added"]
    check(removed["version"] == old and added["version"] == new, "wrong replaced packages")
    parents = sorted(row["id"] for row in rows if removed["id"] in row["dependencies"])
    expected = [{"id": key, "dependencies": {"removed": [removed["id"]], "added": [added["id"]]}}
                for key in parents]
    check(parents and delta["changed"] == expected, "incorrect incoming edge changes")

    lock.write_text(text.replace(reference, f'"getrandom {new}"', 1))
    run(home, "inventory", mirror, error="missing dependency:")
    lock.write_text(text.replace(reference, '"getrandom"', 1))
    run(home, "inventory", mirror, error="ambiguous dependency:")
    print(f"OK replaced getrandom {old} -> {new} in copy, {len(parents)} edges; missing/ambiguous refs rejected")


def verify_sources(home):
    root = home / "fixture"
    root.mkdir()
    (root / "Cargo.toml").write_text('[workspace]\n[package]\nname="app"\nversion="1.0.0"\n')
    private = "git+https://user:PRIVATE_FIXTURE@example.invalid/repo?token=PRIVATE_FIXTURE"
    local = f"git+file://{home}/PRIVATE_FIXTURE"
    lock = root / "Cargo.lock"
    text = f'''version = 3
[[package]]
name = "app"
version = "1.0.0"
dependencies = ["lib 2.0.0 ({private})", "helper"]
[[package]]
name = "lib"
version = "2.0.0"
source = "{private}#{'a' * 40}"
[[package]]
name = "lib"
version = "2.0.0"
source = "{local}#{'b' * 40}"
[[package]]
name = "helper"
version = "1.0.0"
source = "registry+https://example.invalid/PRIVATE_FIXTURE"
checksum = "{'c' * 64}"
'''
    lock.write_text(text)
    before = home / "fixture.json"
    before.write_bytes(run(home, "inventory", root))
    rows = json.loads(before.read_bytes())["packages"]
    libs = {p["id"] for p in rows if p["source"] == "git"}
    check(len(libs) == 2, "merged distinct sources")
    app, = [p for p in rows if p["source"] == "workspace"]
    first, = libs.intersection(app["dependencies"])
    second, = libs - {first}
    lock.write_text(text.replace(f"({private})", f"({local})").replace("c" * 64, "d" * 64))
    delta = json.loads(run(home, "diff", before, root))
    check(not delta["added"] and not delta["removed"] and not delta["version_changes"],
          "checksum or edge change misreported as a package replacement")
    edge, checksum = delta["changed"]
    check(edge["dependencies"] == {"removed": [first], "added": [second]}, "wrong qualified edge")
    check(checksum["checksum"] == {"before": "c" * 64, "after": "d" * 64}, "missed checksum change")
    lock.write_text(text.replace(f" ({private})", ""))
    run(home, "inventory", root, error="ambiguous dependency:")
    lock.write_text(text.replace(f"({private})", f"({private}-missing)"))
    run(home, "inventory", root, error="missing dependency:")
    lock.write_text(text.replace("c" * 64, private))
    run(home, "inventory", root, error="invalid lock checksum")
    lock.write_text(text.replace('name = "app"', 'name = "other"'))
    run(home, "inventory", root, error="missing workspace package")
    lock.write_text(text)
    before.write_bytes(before.read_bytes().replace(b'"app"', json.dumps(private).encode()))
    run(home, "diff", root, before, error="invalid package name")
    run(home, "inventory", root, private, error="invalid arguments")
    run(home, local, error="invalid arguments")
    lock.write_text('source = "PRIVATE_FIXTURE')
    run(home, "inventory", root, error="cannot read or parse Cargo.lock")
    print("OK source-qualified edges, checksum-only change, workspace mismatch and redaction")


def main():
    with tempfile.TemporaryDirectory(dir=HERE) as tmp:
        home = Path(tmp)
        mirror, members = copy_workspace(home)
        baseline, rows = verify_checkout(home, mirror, members)
        verify_replacement(home, mirror, baseline, rows)
        verify_sources(home)


if __name__ == "__main__":
    main()
