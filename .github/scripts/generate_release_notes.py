#!/usr/bin/env python3
"""Generate structured GitHub Release notes directly from git commit history.

GitHub's built-in `generate_release_notes` only lists merged Pull Requests and
produces an empty changelog for direct-push `main` workflows. This script builds
deterministic, categorized release notes from commits and diff stats between the
previous release tag and the current release commit.
"""
from __future__ import annotations

import argparse
import re
import subprocess
import sys
from collections import OrderedDict
from pathlib import Path

RELEASE_TAG_RE = re.compile(r"^(v\d|main-)")
PROMOTE_PREFIX_RE = re.compile(r"^promote\(([^)]+)\):\s*(.+)$")
NOISE_TAG_RE = re.compile(r"^(?:🐛\s*)?(?:\[Bug单\]\s*)?(?:\[[^\]]+\]\s*)*")

CATEGORY_ORDER = [
    ("fixes", "Bug Fixes"),
    ("features", "Features & Improvements"),
    ("tests", "Tests & Verification"),
    ("chore", "Build, CI & Docs"),
    ("other", "Other Changes"),
]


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


def find_previous_release_tag(repo: Path, sha: str, current_tag: str) -> str | None:
    """Return the most recent release tag reachable from `<sha>^` (excluding current_tag)."""
    parent_check = subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "--verify", f"{sha}^"],
        capture_output=True,
        text=True,
        check=False,
    )
    if parent_check.returncode != 0:
        return None

    # Walk first-parent history and pick the nearest commit that carries a release tag.
    tag_lines = _git(
        repo,
        "for-each-ref",
        "--sort=-creatordate",
        "--format=%(objectname) %(refname:short) %(*objectname)",
        "refs/tags",
    ).splitlines()
    commit_to_tag: dict[str, str] = {}
    for line in tag_lines:
        parts = line.split()
        if len(parts) < 2:
            continue
        obj, tag_name = parts[0], parts[1]
        peeled = parts[2] if len(parts) >= 3 else ""
        target_sha = peeled or obj
        if tag_name == current_tag or not RELEASE_TAG_RE.match(tag_name):
            continue
        commit_to_tag.setdefault(target_sha, tag_name)

    if not commit_to_tag:
        return None

    ancestors = _git(repo, "rev-list", "--first-parent", f"{sha}^", "-n", "500").splitlines()
    for anc in ancestors:
        if anc in commit_to_tag:
            return commit_to_tag[anc]
    return None


def _extract_changes_from_body(body: str) -> list[str]:
    """Extract bullet items under a `Changes:` section in a commit body, if present."""
    items: list[str] = []
    in_changes = False
    for raw_line in body.splitlines():
        line = raw_line.strip()
        if not in_changes:
            if line.lower() in {"changes:", "included changes:", "changelog:"}:
                in_changes = True
            continue
        if not line:
            if items:
                break
            continue
        if line.startswith(("- ", "* ")):
            item = line[2:].strip()
            if item:
                items.append(item)
        else:
            break
    return items


def _clean_subject(subject: str) -> str:
    text = subject.strip()
    m = PROMOTE_PREFIX_RE.match(text)
    if m:
        scope, rest = m.group(1).strip(), m.group(2).strip()
        cleaned_rest = NOISE_TAG_RE.sub("", rest).strip() or rest
        # If the inner title already has a conventional commit prefix, keep it clean.
        if re.match(r"^(fix|feat|perf|refactor|test|ci|docs|chore|build)(\([^)]+\))?:", cleaned_rest, re.I):
            return cleaned_rest
        return f"{cleaned_rest} ({scope})"
    return text


def classify_change(text: str) -> str:
    low = text.lower()
    if re.match(r"^(fix|bug)(\([^)]+\))?[:!]", low) or any(
        tok in low for tok in ("🐛", "bug单", "修复", "bugfix", "hotfix", "regression")
    ):
        return "fixes"
    if re.match(r"^(feat|perf|refactor|improve)(\([^)]+\))?[:!]", low) or any(
        tok in low for tok in ("⚡", "优化", "新增", "支持", "补齐", "feat:")
    ):
        return "features"
    if re.match(r"^(test|bench)(\([^)]+\))?[:!]", low) or any(
        tok in low for tok in ("压测", "回归测试", "单测")
    ):
        return "tests"
    if re.match(r"^(ci|build|docs|chore|style|release)(\([^)]+\))?[:!]", low):
        return "chore"
    return "other"


def collect_commits(repo: Path, prev_tag: str | None, sha: str) -> list[tuple[str, str, str]]:
    """Return list of `(short_sha, subject, body)` for commits in `prev_tag..sha`."""
    rev_range = f"{prev_tag}..{sha}" if prev_tag else f"{sha}^..{sha}"
    check = subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "--verify", rev_range.split("..")[0]],
        capture_output=True,
        text=True,
        check=False,
    )
    if check.returncode != 0:
        rev_range = sha
        args = ["log", "-n", "1", "--format=%h%x1f%s%x1f%b%x1e", sha]
    else:
        args = ["log", "--first-parent", "--format=%h%x1f%s%x1f%b%x1e", rev_range]

    raw = _git(repo, *args)
    commits: list[tuple[str, str, str]] = []
    for record in raw.split("\x1e"):
        record = record.strip("\n")
        if not record:
            continue
        parts = record.split("\x1f")
        if len(parts) < 2:
            continue
        short_sha = parts[0].strip()
        subject = parts[1].strip()
        body = parts[2].strip() if len(parts) >= 3 else ""
        if short_sha and subject:
            commits.append((short_sha, subject, body))
    return commits


def _module_bucket(path: str) -> str:
    parts = path.split("/")
    if len(parts) >= 2 and parts[0] == "crates":
        return f"crates/{parts[1]}"
    if len(parts) >= 2 and parts[0] == ".github":
        return f".github/{parts[1]}"
    if len(parts) >= 2:
        return parts[0]
    return path


def collect_diff_summary(
    repo: Path, prev_tag: str | None, sha: str
) -> tuple[list[tuple[str, int, int, int]], list[tuple[str, int, int]]]:
    """Return (module_rows, file_rows) where module_rows are (module, files, +ins, -del)."""
    if prev_tag:
        numstat = _git(repo, "diff", "--numstat", f"{prev_tag}..{sha}")
    else:
        parent_ok = subprocess.run(
            ["git", "-C", str(repo), "rev-parse", "--verify", f"{sha}^"],
            capture_output=True,
            text=True,
            check=False,
        ).returncode == 0
        if parent_ok:
            numstat = _git(repo, "diff", "--numstat", f"{sha}^..{sha}")
        else:
            numstat = _git(repo, "show", "--numstat", "--format=", sha)

    modules: dict[str, list[int]] = {}
    files: list[tuple[str, int, int]] = []
    for line in numstat.splitlines():
        parts = line.split("\t")
        if len(parts) != 3:
            continue
        add_s, del_s, path = parts
        added = int(add_s) if add_s.isdigit() else 0
        deleted = int(del_s) if del_s.isdigit() else 0
        files.append((path, added, deleted))
        mod = _module_bucket(path)
        entry = modules.setdefault(mod, [0, 0, 0])
        entry[0] += 1
        entry[1] += added
        entry[2] += deleted

    module_rows = sorted(
        ((m, v[0], v[1], v[2]) for m, v in modules.items()),
        key=lambda row: (-(row[2] + row[3]), -row[1], row[0]),
    )
    return module_rows, files


def render_release_notes(
    repo: Path,
    github_repo: str,
    tag: str,
    sha: str,
    prev_tag: str | None = None,
) -> str:
    resolved_prev = prev_tag if prev_tag is not None else find_previous_release_tag(repo, sha, tag)
    commits = collect_commits(repo, resolved_prev, sha)
    module_rows, files = collect_diff_summary(repo, resolved_prev, sha)

    grouped: dict[str, OrderedDict[str, list[str]]] = {
        key: OrderedDict() for key, _ in CATEGORY_ORDER
    }

    for short_sha, subject, body in commits:
        body_items = _extract_changes_from_body(body)
        entries = body_items if body_items else [_clean_subject(subject)]
        for entry in entries:
            cleaned = _clean_subject(entry)
            cat = classify_change(cleaned)
            shas = grouped[cat].setdefault(cleaned, [])
            if short_sha not in shas:
                shas.append(short_sha)

    lines: list[str] = []
    short_head = sha[:12]
    if resolved_prev:
        lines.append(
            f"Automated build from commit `{short_head}` (changes since `{resolved_prev}`)."
        )
    else:
        lines.append(f"Automated build from commit `{short_head}` (`{sha}`).")
    lines.append("")

    has_any_section = False
    for key, title in CATEGORY_ORDER:
        items = grouped[key]
        if not items:
            continue
        has_any_section = True
        lines.append(f"### {title}")
        for text, shas in items.items():
            refs = ", ".join(f"`{s}`" for s in shas)
            lines.append(f"- {text} ({refs})")
        lines.append("")

    if not has_any_section:
        lines.append("### Changes")
        lines.append(f"- Maintenance build at `{short_head}`.")
        lines.append("")

    if module_rows:
        total_files = len(files)
        total_add = sum(a for _, a, _ in files)
        total_del = sum(d for _, _, d in files)
        lines.append("### Changed Modules")
        for mod, fcount, added, deleted in module_rows[:10]:
            unit = "file" if fcount == 1 else "files"
            lines.append(f"- `{mod}`: {fcount} {unit} (`+{added}` / `-{deleted}`)")
        if len(module_rows) > 10:
            lines.append(f"- ... and {len(module_rows) - 10} more modules")
        lines.append("")
        total_unit = "file" if total_files == 1 else "files"
        lines.append("<details>")
        lines.append(
            f"<summary>Changed files ({total_files} {total_unit}, +{total_add} / -{total_del})</summary>"
        )
        lines.append("")
        for path, added, deleted in files[:60]:
            lines.append(f"- `{path}` (`+{added}` / `-{deleted}`)")
        if len(files) > 60:
            lines.append(f"- ... and {len(files) - 60} more files")
        lines.append("")
        lines.append("</details>")
        lines.append("")

    lines.extend(
        [
            "### Artifacts",
            "- `rust-paseo-linux-x86_64.tar.gz` (Linux x86_64)",
            "- `rust-paseo-linux-aarch64.tar.gz` (Linux ARM64)",
            "- `SHA256SUMS`",
            "",
            "### Verify Checksum",
            "```bash",
            "sha256sum -c SHA256SUMS",
            "```",
            "",
        ]
    )

    if resolved_prev:
        lines.append(
            f"**Full Changelog**: https://github.com/{github_repo}/compare/{resolved_prev}...{tag}"
        )
    else:
        lines.append(f"**Commit**: https://github.com/{github_repo}/commit/{sha}")

    return "\n".join(lines).rstrip() + "\n"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Generate GitHub Release notes from git history.")
    parser.add_argument("--repo-dir", default=".", help="Path to git repository root")
    parser.add_argument("--github-repo", required=True, help="owner/repo slug")
    parser.add_argument("--tag", required=True, help="Release tag name")
    parser.add_argument("--sha", required=True, help="Target commit SHA")
    parser.add_argument("--prev-tag", default=None, help="Explicit previous release tag (optional)")
    parser.add_argument("--output", default="-", help="Output markdown path or '-' for stdout")
    args = parser.parse_args(argv)

    notes = render_release_notes(
        repo=Path(args.repo_dir).resolve(),
        github_repo=args.github_repo,
        tag=args.tag,
        sha=args.sha,
        prev_tag=args.prev_tag,
    )
    if args.output == "-":
        sys.stdout.write(notes)
    else:
        out = Path(args.output)
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(notes, encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
