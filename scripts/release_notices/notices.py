#!/usr/bin/env python3
"""Index local Cargo.lock license evidence. Exit 1 for gaps, 2 for invalid input."""

import hashlib
import io
import json
import os
from pathlib import Path
import re
import sys
import tarfile
import tomllib
import zlib

# Import the existing inventory without writing into release_sbom/.
sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from release_sbom import sbom


CRATES_IO = hashlib.sha256(b"registry+https://github.com/rust-lang/crates.io-index").hexdigest()
# Cargo's sparse and git-index cache layouts. Never infer a source from a glob.
BUCKETS = ("index.crates.io-1949cf8c6b5b557f", "index.crates.io-6f17d22bba15001f",
           "github.com-1ecc6299db9ec823")
MAX_ARCHIVE = 64 * 1024 * 1024
MAX_FILE = 1024 * 1024

# A conservative subset, not an SPDX validator. Unknown identifiers and
# malformed expressions must not turn into positive evidence.
IDENTIFIERS = """0BSD Apache-2.0 BSD-1-Clause BSD-2-Clause BSD-3-Clause BSL-1.0
CDLA-Permissive-2.0 ISC LGPL-2.1-or-later MIT MIT-0 MPL-2.0 Unicode-3.0 Unlicense Zlib"""
TERM = r"(?:Apache-2\.0 WITH LLVM-exception|" + "|".join(map(re.escape, IDENTIFIERS.split())) + ")"
OP = r"(?: OR | AND |/)"  # includes legacy Cargo slash declarations
ATOM = rf"(?:{TERM}|\({TERM}(?:{OP}{TERM})*\))"
EXPRESSION = re.compile(rf"{ATOM}(?:{OP}{ATOM})*")
LICENSE = re.compile(r"(?:(?:un)?licen[cs]e|copying)(?:[._-][a-z0-9._+-]+)?|licenses/[a-z0-9][a-z0-9._+-]*",
                     re.ASCII | re.I)
NOTICE = re.compile(r"(?:notice|copyright)(?:[._-][a-z0-9._+-]+)?", re.ASCII | re.I)
RELATIVE = re.compile(r"(?:[A-Za-z0-9_-][A-Za-z0-9._+-]*/)*[A-Za-z0-9_-][A-Za-z0-9._+-]*")


class Gap(Exception):
    """One fixed reason code, never a source string, path or raw exception."""


def cached_bytes(cache, row, stem):
    if row["source"] != "registry" or row["source_sha256"] != CRATES_IO:
        raise Gap("unsupported_source")
    if not row["checksum"]:
        raise Gap("missing_checksum")
    candidates = []
    for bucket in BUCKETS:
        directory = cache / bucket
        path = directory / (stem + ".crate")
        if directory.is_symlink() or path.is_symlink():
            raise Gap("unsafe_cache")
        if path.is_file():
            candidates.append(path)
    if not candidates:
        raise Gap("missing_archive")
    if len(candidates) != 1:
        raise Gap("duplicate_archive")
    with candidates[0].open("rb") as stream:
        data = stream.read(MAX_ARCHIVE + 1)
    if len(data) > MAX_ARCHIVE:
        raise Gap("oversized_archive")
    if hashlib.sha256(data).hexdigest() != row["checksum"].lower():
        raise Gap("checksum_mismatch")
    return data


def members(archive, stem):
    files = {}
    for member in archive:
        root, _, name = member.name.partition("/")
        if root != stem:
            raise Gap("archive_root_mismatch")
        if member.isdir() and not name:
            continue
        if "\\" in name or any(part in ("", ".", "..") for part in name.split("/")):
            raise Gap("unsafe_member")
        if member.isdir():
            continue
        if not member.isfile():
            raise Gap("unsafe_member")
        if name in files:
            raise Gap("duplicate_member")
        files[name] = member
    return files


def read_file(archive, member):
    if member.size > MAX_FILE:
        raise Gap("oversized_file")
    with archive.extractfile(member) as stream:
        return stream.read()


def file_kind(name, declared):
    if NOTICE.fullmatch(name):
        return "notice"
    if name == declared or LICENSE.fullmatch(name):
        return "license"
    # A bundled component's license is useful evidence, not the parent license.
    if "/" in name and RELATIVE.fullmatch(name):
        leaf = name.rpartition("/")[2]
        if LICENSE.fullmatch(leaf):
            return "nested_license"
        if NOTICE.fullmatch(leaf):
            return "nested_notice"
    return None


def evidence(archive, files, package):
    reasons = set()
    license_id = package.get("license")
    if not isinstance(license_id, str) or len(license_id) > 256 or not EXPRESSION.fullmatch(license_id):
        reasons.add("missing_license" if license_id is None else "unknown_license")
        license_id = None
    declared = package.get("license-file")
    if declared is not None:
        if not isinstance(declared, str) or not RELATIVE.fullmatch(declared) or declared == "Cargo.toml":
            reasons.add("unsafe_license_file")
            declared = None
        elif declared not in files:
            reasons.add("missing_license_file")

    texts = []
    for name, member in files.items():
        kind = file_kind(name, declared)
        if kind is None:
            continue
        data = read_file(archive, member)
        try:
            text = data.decode("utf-8-sig").strip()
        except UnicodeDecodeError:
            text = ""
        if "\0" in text or text.upper() in {"", "UNKNOWN", "NONE", "NOASSERTION", "TBD", "TODO", "N/A"}:
            reasons.add("invalid_text")
            continue
        texts.append({"file": name, "kind": kind, "bytes": len(data),
                      "sha256": hashlib.sha256(data).hexdigest()})
    if not any(item["kind"] == "license" for item in texts):
        reasons.add("missing_license_text")
    return license_id, declared, sorted(texts, key=lambda item: item["file"]), sorted(reasons)


def inspect(cache, row):
    stem = f"{row['name']}-{row['version']}"
    data = cached_bytes(cache, row, stem)
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as archive:
        files = members(archive, stem)
        if "Cargo.toml" not in files:
            raise Gap("missing_manifest")
        try:
            package = tomllib.loads(read_file(archive, files["Cargo.toml"]).decode())["package"]
        except (KeyError, ValueError, RecursionError):
            raise Gap("invalid_manifest") from None
        if not isinstance(package, dict) or (package.get("name"), package.get("version")) != (
                row["name"], row["version"]):
            raise Gap("manifest_mismatch")
        return evidence(archive, files, package)


def report(packages, cache):
    workspace = []
    index = []
    gaps = []
    for identity in sorted(packages):
        row = packages[identity]
        if row["source"] == "workspace":
            workspace.append(identity)
            continue
        item = {k: row[k] for k in ("id", "name", "version", "source", "source_sha256", "checksum")}
        license_id, declared, files = None, None, []
        try:
            license_id, declared, files, reasons = inspect(cache, row)
        except Gap as exc:
            reasons = [str(exc)]
        except (OSError, EOFError, tarfile.TarError, zlib.error, ValueError, OverflowError):
            reasons = ["unreadable_archive"]
        if reasons:
            gaps.append({"id": identity, "reasons": reasons})
        index.append({**item, "license": license_id, "license_file": declared, "files": files})
    return {**sbom.SCOPE, "format": "rp-7y-notices-v1", "complete": not gaps,
            "counts": {"locked": len(packages), "workspace": len(workspace),
                       "dependencies": len(index), "covered": len(index) - len(gaps), "gaps": len(gaps)},
            "workspace": workspace, "index": index, "gaps": gaps}


def unique_keys(pairs):
    obj = dict(pairs)
    sbom.require(len(obj) == len(pairs), "duplicate SBOM key")
    return obj


def main():
    parser = sbom.SafeParser(prog="notices.py", description=__doc__, allow_abbrev=False)
    parser.add_argument("--root", type=Path, default=sbom.ROOT, help="Cargo workspace (default: checkout)")
    parser.add_argument("--sbom", type=Path, help="also require an exact rp-5s inventory snapshot")
    parser.add_argument("--cache", type=Path, help="registry/cache directory (default: Cargo home)")
    args = parser.parse_args()
    try:
        packages = sbom.inventory(args.root)
        if args.sbom:
            saved = json.loads(args.sbom.read_bytes(), object_pairs_hook=unique_keys)
            sbom.require(saved == sbom.report(packages), "SBOM does not match workspace")
        cache = args.cache or Path(os.environ.get("CARGO_HOME") or Path.home() / ".cargo") / "registry/cache"
        output = report(packages, cache)
    except sbom.InvalidInput as exc:
        parser.exit(2, f"error: {exc}\n")
    except (OSError, ValueError, TypeError, KeyError, AttributeError, RuntimeError, OverflowError):
        parser.exit(2, "error: unreadable or malformed input\n")
    sys.stdout.buffer.write((json.dumps(output, sort_keys=True, indent=2) + "\n").encode("ascii"))
    return 0 if output["complete"] else 1


if __name__ == "__main__":
    sys.exit(main())
