#!/usr/bin/env python3
"""Resolve deterministic SemVer release tags (`v<major>.<minor>.<patch>`) for main builds."""
from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from pathlib import Path

WORKSPACE_VERSION_RE = re.compile(
    r'\[workspace\.package\][^\[]*?\bversion\s*=\s*"(\d+)\.(\d+)\.\d+"',
    re.DOTALL,
)


def _git(repo: Path, *args: str, check: bool = True) -> str:
    res = subprocess.run(
        ["git", "-C", str(repo), *args],
        capture_output=True,
        text=True,
        check=False,
    )
    if check and res.returncode != 0:
        raise RuntimeError(f"git {' '.join(args)} failed: {res.stderr.strip()}")
    return res.stdout


def read_major_minor(repo: Path) -> tuple[int, int]:
    cargo_toml = repo / "Cargo.toml"
    if cargo_toml.is_file():
        text = cargo_toml.read_text(encoding="utf-8")
        m = WORKSPACE_VERSION_RE.search(text)
        if m:
            return int(m.group(1)), int(m.group(2))
    return 0, 1


def resolve_version_tag(
    repo: Path,
    *,
    ref_type: str,
    ref_name: str,
    sha: str,
) -> tuple[str, str]:
    """Return `(tag, release_name)` for the target ref/commit.

    - Tag pushes (`ref_type == "tag"`) keep their explicit tag name.
    - Branch builds (`main`) reuse an existing `v<major>.<minor>.<N>` tag if one
      already points at `sha` (idempotent reruns), otherwise allocate
      `v<major>.<minor>.<max+1>` starting at `.1`.
    """
    if ref_type == "tag":
        return ref_name, f"rust-paseo {ref_name}"

    major, minor = read_major_minor(repo)
    prefix = f"v{major}.{minor}."
    pat = re.compile(rf"^v{major}\.{minor}\.(\d+)$")

    # Idempotent rerun: reuse an existing SemVer tag already pointing to this commit.
    existing_on_sha = _git(repo, "tag", "--points-at", sha).splitlines()
    sha_matches = []
    for t in existing_on_sha:
        m = pat.match(t.strip())
        if m:
            sha_matches.append((int(m.group(1)), t.strip()))
    if sha_matches:
        _, tag = max(sha_matches)
        return tag, f"rust-paseo {tag}"

    all_tags = _git(repo, "tag", "-l", f"{prefix}*").splitlines()
    max_patch = 0
    for t in all_tags:
        m = pat.match(t.strip())
        if m:
            max_patch = max(max_patch, int(m.group(1)))

    tag = f"{prefix}{max_patch + 1}"
    return tag, f"rust-paseo {tag}"


def should_mark_latest(
    repo: Path,
    *,
    ref_type: str,
    sha: str,
    latest_sha: str | None,
) -> bool:
    if ref_type == "tag":
        return True
    if not latest_sha or not re.fullmatch(r"[0-9a-f]{40}", latest_sha) or latest_sha == sha:
        return True
    res = subprocess.run(
        ["git", "-C", str(repo), "merge-base", "--is-ancestor", sha, latest_sha],
        capture_output=True,
        text=True,
        check=False,
    )
    return res.returncode != 0


def query_latest_release_sha(github_repo: str) -> str | None:
    res = subprocess.run(
        ["gh", "api", f"repos/{github_repo}/releases/latest", "--jq", ".target_commitish // empty"],
        capture_output=True,
        text=True,
        check=False,
    )
    if res.returncode != 0:
        return None
    val = res.stdout.strip()
    return val or None


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Resolve SemVer GitHub Release tag and metadata.")
    parser.add_argument("--repo-dir", default=".", help="Path to git repository root")
    parser.add_argument("--github-repo", required=True, help="owner/repo slug")
    parser.add_argument("--ref-type", required=True, help="GITHUB_REF_TYPE (branch or tag)")
    parser.add_argument("--ref-name", required=True, help="GITHUB_REF_NAME")
    parser.add_argument("--sha", required=True, help="GITHUB_SHA")
    parser.add_argument("--latest-sha", default=None, help="Override current latest release SHA (for testing)")
    parser.add_argument("--github-output", default=None, help="Path to GITHUB_OUTPUT file")
    args = parser.parse_args(argv)

    repo = Path(args.repo_dir).resolve()
    tag, name = resolve_version_tag(
        repo,
        ref_type=args.ref_type,
        ref_name=args.ref_name,
        sha=args.sha,
    )
    latest_sha = args.latest_sha if args.latest_sha is not None else query_latest_release_sha(args.github_repo)
    make_latest = should_mark_latest(
        repo,
        ref_type=args.ref_type,
        sha=args.sha,
        latest_sha=latest_sha,
    )
    payload = {
        "tag": tag,
        "name": name,
        "make_latest": "true" if make_latest else "false",
    }
    if args.github_output:
        with Path(args.github_output).open("a", encoding="utf-8") as fh:
            for k, v in payload.items():
                fh.write(f"{k}={v}\n")
    print(json.dumps(payload, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
