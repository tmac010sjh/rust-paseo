#!/usr/bin/env python3
"""Compare two local, same-commit Linux releases without running their contents."""
from __future__ import annotations

import argparse
import gzip
import hashlib
import io
import json
from pathlib import Path
import struct
import sys
import tarfile
import zlib

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "release"))
import pipeline


def gzip_header(stream) -> tuple[bytes, dict]:
    """Split the first RFC 1952 header, not the deflate data or CRC trailer."""
    # Bound optional strings; release filenames are ordinary filesystem names.
    data = stream.read(256 * 1024)
    magic, method, flags, mtime, xfl, os_id = struct.unpack_from("<2sBBIBB", data)
    if magic != b"\x1f\x8b" or method != 8 or flags & 0xe0:
        raise ValueError("invalid gzip header")
    fields = {"flags": flags, "mtime": mtime, "xfl": xfl, "os": os_id}
    end = 10
    if flags & 4:  # FEXTRA
        size, = struct.unpack_from("<H", data, end)
        end += 2
        fields["extra_sha256"] = hashlib.sha256(data[end:end + size]).hexdigest()
        end += size
    for flag, key in ((8, "filename_sha256"), (16, "comment_sha256")):
        if flags & flag:
            stop = data.find(b"\0", end)
            if stop < 0:
                raise ValueError("unterminated or oversized gzip header")
            fields[key] = hashlib.sha256(data[end:stop]).hexdigest()
            end = stop + 1
    if flags & 2:  # FHCRC
        fields["crc16"], = struct.unpack_from("<H", data, end)
        end += 2
    stream.seek(end)
    return data[:end], fields


class DigestReader:
    """Replay an already inspected prefix and hash exactly what the decoder sees."""

    def __init__(self, stream, header: bytes = b""):
        self.stream = stream
        self.prefix = io.BytesIO(header)
        self.digest = hashlib.sha256(header)
        self.body = hashlib.sha256() if header else None

    def read(self, size: int = -1) -> bytes:
        prefix = self.prefix.read(size)
        data = self.stream.read(size - len(prefix) if size >= 0 else -1)
        self.digest.update(data)
        if self.body is not None:
            self.body.update(data)
        return prefix + data


def members(tar: DigestReader) -> dict:
    result = {}
    with tarfile.open(fileobj=tar, mode="r|") as archive:
        for entry in archive:
            if entry.name not in pipeline.RELEASE_MEMBERS or entry.name in result or not entry.isfile():
                raise ValueError("unexpected release member")
            with archive.extractfile(entry) as source:
                digest = hashlib.file_digest(source, "sha256").hexdigest()
            pax = entry.pax_headers.copy()
            # Preserve subsecond PAX timestamps without rounding through float.
            times = {"mtime": pax.pop("mtime", str(entry.mtime))}
            for key in ("atime", "ctime"):
                if key in pax:
                    times[key] = pax.pop(key)
            metadata = [entry.type.hex(), entry.uid, entry.gid, entry.uname, entry.gname, pax]
            result[entry.name] = {
                "size_bytes": entry.size, "sha256": digest, "mode": f"{entry.mode:04o}",
                "time": times,
                "metadata_sha256": hashlib.sha256(json.dumps(metadata, sort_keys=True).encode()).hexdigest(),
            }
    if result.keys() != pipeline.RELEASE_MEMBERS:
        raise ValueError("incomplete release archive")
    # tarfile may stop at the first end block. Include all padding and force
    # gzip trailer validation, even when the last member ended on a block edge.
    while tar.read(1024 * 1024):
        pass
    return result


def inspect(artifact: dict) -> dict:
    with artifact["path"].open("rb") as raw:
        header, fields = gzip_header(raw)
        package = DigestReader(raw, header)
        with gzip.GzipFile(fileobj=package, mode="rb") as decoder:
            tar = DigestReader(decoder)
            files = members(tar)
        if package.digest.hexdigest() != artifact["sha256"]:
            raise ValueError("archive changed after release validation")
    return {
        "archive_sha256": artifact["sha256"],
        "archive_size_bytes": artifact["inspection"]["archive_size_bytes"],
        "gzip_header": fields, "gzip_body_sha256": package.body.hexdigest(),
        "tar_sha256": tar.digest.hexdigest(), "order": list(files), "members": files,
    }


def compare_target(before: dict, after: dict) -> dict:
    diffs = {}
    for kind, fields in (("content", ("sha256", "size_bytes")), ("permissions", ("mode",)),
                         ("time", ("time",)), ("metadata", ("metadata_sha256",))):
        changed = [name for name in sorted(pipeline.RELEASE_MEMBERS)
                   if any(before["members"][name][key] != after["members"][name][key] for key in fields)]
        if changed:
            diffs[kind] = changed
    if before["order"] != after["order"]:
        diffs["order"] = True
    tar_equal = before["tar_sha256"] == after["tar_sha256"]
    if not tar_equal and not diffs:
        diffs["tar_encoding"] = True
    left, right = before["gzip_header"], after["gzip_header"]
    if left != right:
        diffs["gzip_header"] = sorted(key for key in left.keys() | right.keys()
                                      if left.get(key) != right.get(key))
    # Different tar bytes normally change both deflate and the trailer. Only
    # attribute a difference to compression itself given identical input bytes.
    if tar_equal and before["gzip_body_sha256"] != after["gzip_body_sha256"]:
        diffs["compression"] = True
    return {
        "archive_equal": before["archive_sha256"] == after["archive_sha256"],
        "tar_equal": tar_equal, "content_equal": "content" not in diffs,
        "differences": diffs, "before": before, "after": after,
    }


def release(path: Path) -> tuple[str, dict]:
    manifest, artifacts = pipeline.validate_release(path / "release-manifest.json" if path.is_dir() else path)
    return manifest["source_commit"], {item["target"]: item for item in artifacts}


def compare(before: Path, after: Path) -> dict:
    commit, left = release(before)
    other, right = release(after)
    if commit != other:
        raise ValueError("source commits differ")
    targets = {}
    for name in sorted(pipeline.REQUIRED_TARGETS):
        result = compare_target(inspect(left[name]), inspect(right[name]))
        targets[name] = {"triple": left[name]["triple"], **result}
    return {
        "report_version": 1, "source_commit": commit, "targets": targets,
        **{field: all(item[field] for item in targets.values())
           for field in ("archive_equal", "tar_equal", "content_equal")},
    }


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, epilog="Exit: 0 byte-identical packages, 1 packages differ, 2 invalid inputs.")
    parser.add_argument("before", type=Path, help="first release manifest or directory")
    parser.add_argument("after", type=Path, help="second release manifest or directory")
    args = parser.parse_args()
    try:
        report = compare(args.before, args.after)
    except (OSError, ValueError, RuntimeError, EOFError, OverflowError, tarfile.TarError,
            struct.error, zlib.error) as error:
        reason = error.strerror or type(error).__name__ if isinstance(error, OSError) else str(error)
        parser.exit(2, f"cannot compare releases: {reason}\n")
    print(json.dumps(report, sort_keys=True, indent=2))
    return 0 if report["archive_equal"] else 1


if __name__ == "__main__":
    sys.exit(main())
