#!/usr/bin/env python3
"""Offline Cargo.lock inventory and comparison, not a list of shipped files."""

import argparse
from collections import defaultdict
import hashlib
import json
from pathlib import Path
import re
import sys
import tomllib


ROOT = Path(__file__).resolve().parents[2]
SCOPE = {"scope": "cargo-lock", "packaged_contents": None}
NAME = r"[A-Za-z0-9_-]+"
VERSION = r"[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?(?:\+[0-9A-Za-z.-]+)?"
REFERENCE = re.compile(rf"({NAME})(?: ({VERSION})(?: \((.+)\))?)?")
SHA256 = re.compile(r"[0-9a-fA-F]{64}")


class InvalidInput(Exception):
    """Only fixed messages and validated package coordinates may reach stderr."""


def require(condition, message):
    if not condition:
        raise InvalidInput(message)


def coordinates(name, version):
    require(isinstance(name, str) and re.fullmatch(NAME, name), "invalid package name")
    require(isinstance(version, str) and re.fullmatch(VERSION, version), "invalid package version")
    return name, version


def read_toml(root, relative):
    path = (root / relative).resolve()
    require(path.is_relative_to(root), "input outside workspace")
    try:
        with path.open("rb") as stream:
            return tomllib.load(stream)
    except (OSError, ValueError):
        kind = "Cargo.lock" if relative == "Cargo.lock" else "Cargo.toml"
        raise InvalidInput(f"cannot read or parse {kind}") from None


def workspace_members(root):
    manifest = read_toml(root, "Cargo.toml")
    workspace = manifest["workspace"]
    paths = workspace.get("members", [])
    require(isinstance(paths, list), "invalid workspace members")
    members = set()
    if "package" in manifest:
        paths = [".", *paths]
    for path in paths:
        require(isinstance(path, str) and not Path(path).is_absolute(), "invalid member path")
        member = manifest if path == "." else read_toml(root, Path(path) / "Cargo.toml")
        package = member["package"]
        version = package["version"]
        if isinstance(version, dict) and version.get("workspace") is True:
            version = workspace["package"]["version"]
        members.add(coordinates(package["name"], version))
    require(members, "no workspace members")
    return members


def source_kind(source):
    scheme = source.partition("+")[0]
    return {"registry": "registry", "sparse": "registry", "git": "git", "path": "path"}.get(
        scheme, "other"
    )


def package_row(name, version, kind, fingerprint, checksum):
    """Apply the same public field allowlist to lock data and saved inventories."""
    coordinates(name, version)
    require(kind in ("workspace", "path", "registry", "git", "other"), "invalid source kind")
    require(checksum is None or SHA256.fullmatch(checksum), "invalid lock checksum")
    identity = f"{name}@{version}:{kind}"
    if fingerprint is None:
        require(kind in ("workspace", "path"), "missing source fingerprint")
    else:
        require(kind != "workspace" and SHA256.fullmatch(fingerprint), "invalid source fingerprint")
        identity += ":" + fingerprint
    return {"id": identity, "name": name, "version": version, "source": kind,
            "source_sha256": fingerprint, "checksum": checksum, "dependencies": []}


def resolve(reference, owner, by_name):
    match = REFERENCE.fullmatch(reference)
    require(match, f"invalid dependency reference in {owner}")
    name, version, qualifier = match.groups()
    targets = []
    for locked_version, source, identity in by_name.get(name, ()):
        if version is not None and version != locked_version:
            continue
        # A git edge may omit the precise revision fragment of the locked source.
        if qualifier is not None and qualifier != source:
            if not source.startswith("git+") or source.partition("#")[0] != qualifier:
                continue
        targets.append(identity)
    label = name if version is None else f"{name}@{version}"
    require(targets, f"missing dependency: {owner} -> {label}")
    require(len(targets) == 1, f"ambiguous dependency: {owner} -> {label} ({len(targets)} matches)")
    return targets[0]


def inventory(root):
    root = root.resolve()
    members = workspace_members(root)
    lock = read_toml(root, "Cargo.lock")
    require(lock.get("version") in (3, 4), "unsupported Cargo.lock version")
    packages = {}
    by_name = defaultdict(list)
    references = {}
    found = set()
    for entry in lock["package"]:
        name, version = coordinates(entry["name"], entry["version"])
        source = entry.get("source")
        fingerprint = None
        if source is not None:
            require(isinstance(source, str) and source, "invalid lock source")
            kind = source_kind(source)
            fingerprint = hashlib.sha256(source.encode()).hexdigest()
        elif (name, version) in members:
            kind = "workspace"
            found.add((name, version))
        else:
            kind = "path"
        row = package_row(name, version, kind, fingerprint, entry.get("checksum"))
        identity = row["id"]
        require(identity not in packages, f"duplicate locked package: {name}@{version}")
        packages[identity] = row
        by_name[name].append((version, source or "", identity))
        references[identity] = entry.get("dependencies", [])
    if members - found:
        name, version = min(members - found)
        raise InvalidInput(f"missing workspace package in Cargo.lock: {name}@{version}")

    # Resolve only after indexing *all* versions and sources, including forward references.
    for identity, refs in references.items():
        row = packages[identity]
        owner = f"{row['name']}@{row['version']}"
        require(isinstance(refs, list), f"invalid dependencies in {owner}")
        edges = [resolve(ref, owner, by_name) for ref in refs]
        require(len(edges) == len(set(edges)), f"duplicate dependency in {owner}")
        row["dependencies"] = sorted(edges)
    return packages


def report(packages):
    return {**SCOPE, "format": "rp-5s-inventory-v1",
            "packages": [packages[key] for key in sorted(packages)]}


def load_input(path):
    if path.is_dir():
        return inventory(path)
    # Never copy arbitrary JSON (especially extra fields or dangling IDs) into a diff.
    data = json.loads(path.read_bytes())
    packages = {}
    for saved in data["packages"]:
        row = package_row(saved["name"], saved["version"], saved["source"],
                          saved["source_sha256"], saved["checksum"])
        row["dependencies"] = saved["dependencies"]
        packages[row["id"]] = row
    require(packages and report(packages) == data, "invalid saved inventory")
    for row in packages.values():
        edges = row["dependencies"]
        require(isinstance(edges, list) and edges == sorted(set(edges)), "invalid saved edges")
        require(all(edge in packages for edge in edges), "missing dependency in saved inventory")
    return packages


def version_sets(packages):
    result = defaultdict(set)
    for row in packages.values():
        result[row["name"]].add(row["version"])
    return result


def diff(before, after):
    old, new = version_sets(before), version_sets(after)
    versions = [{"name": name, "before": sorted(old[name]), "after": sorted(new[name])}
                for name in sorted(old.keys() & new.keys()) if old[name] != new[name]]
    changed = []
    for key in sorted(before.keys() & after.keys()):
        left, right = before[key], after[key]
        if left == right:
            continue
        change = {"id": key}
        if left["checksum"] != right["checksum"]:
            change["checksum"] = {"before": left["checksum"], "after": right["checksum"]}
        if left["dependencies"] != right["dependencies"]:
            a, b = set(left["dependencies"]), set(right["dependencies"])
            change["dependencies"] = {"added": sorted(b - a), "removed": sorted(a - b)}
        changed.append(change)
    return {**SCOPE, "format": "rp-5s-diff-v1", "version_changes": versions,
            "added": [after[k] for k in sorted(after.keys() - before.keys())],
            "removed": [before[k] for k in sorted(before.keys() - after.keys())],
            "changed": changed}


class SafeParser(argparse.ArgumentParser):
    def error(self, message):
        # argparse includes the raw argument in unknown-command and extra-argument errors.
        super().error("invalid arguments (see --help)")


def main():
    parser = SafeParser(prog="sbom.py", description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    scan = commands.add_parser("inventory", help="read a local Cargo workspace")
    scan.add_argument("root", type=Path, nargs="?", default=ROOT)
    compare = commands.add_parser("diff", help="compare saved inventories or workspaces")
    compare.add_argument("before", type=Path)
    compare.add_argument("after", type=Path)
    args = parser.parse_args()
    try:
        if args.command == "inventory":
            output = report(inventory(args.root))
        else:
            output = diff(load_input(args.before), load_input(args.after))
    except InvalidInput as exc:
        parser.exit(2, f"error: {exc}\n")
    except (OSError, ValueError, TypeError, KeyError, AttributeError, RuntimeError):
        parser.exit(2, "error: unreadable or malformed input\n")
    sys.stdout.buffer.write((json.dumps(output, sort_keys=True, indent=2) + "\n").encode("ascii"))


if __name__ == "__main__":
    main()
