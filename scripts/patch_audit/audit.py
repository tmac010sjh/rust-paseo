#!/usr/bin/env python3
"""Offline, redacted audit of one explicitly supplied Git patch."""

import argparse
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
from collections import Counter


class Unavailable(Exception):
    """Only fixed, non-sensitive reason codes may reach the report."""


class Git:
    def __init__(self, root, git_dir):
        self.root = root
        self.git_dir = git_dir
        # Don't inherit a caller's index, object paths, tracing, configuration or
        # transport. Run outside the source even for the read-only commands.
        self.env = {
            "PATH": os.environ.get("PATH", os.defpath), "HOME": str(root),
            "TMPDIR": str(root), "LC_ALL": "C", "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_CONFIG_GLOBAL": os.devnull, "GIT_ATTR_NOSYSTEM": "1",
            "GIT_ALLOW_PROTOCOL": "", "GIT_NO_LAZY_FETCH": "1",
            "GIT_TERMINAL_PROMPT": "0", "GIT_NO_REPLACE_OBJECTS": "1",
            "GIT_OPTIONAL_LOCKS": "0", "GIT_GRAFT_FILE": str(root / "no-grafts"),
        }

    def run(self, *args, ok=(0,), data=None, stdin=None, stdout=subprocess.PIPE):
        cmd = ["git", "-c", "core.hooksPath=" + os.devnull, "-c", "core.fsmonitor=false",
               "--git-dir=" + str(self.git_dir), *args]
        try:
            result = subprocess.run(cmd, cwd=self.root, env=self.env, input=data, stdin=stdin,
                                    stdout=stdout, stderr=subprocess.DEVNULL, timeout=120)
        except (OSError, subprocess.TimeoutExpired):
            raise Unavailable("git_error") from None
        if result.returncode not in ok:
            raise Unavailable("git_error")
        return result


def snapshot(root, repo, commits):
    if not repo.is_dir():
        raise Unavailable("invalid_repository")
    # Explicit git-dir accepts a linked worktree's .git file too. Never discover
    # a parent repository, resolve branch expressions or enumerate refs.
    dot_git = repo / ".git"
    source = Git(root, dot_git if dot_git.exists() else repo)
    fmt = source.run("rev-parse", "--show-object-format").stdout.strip()
    length = {b"sha1": 40, b"sha256": 64}.get(fmt)
    if not length:
        raise Unavailable("unsupported_repository")
    if source.run("rev-parse", "--is-shallow-repository").stdout != b"false\n":
        raise Unavailable("shallow_history")
    commits = [c.lower() for c in commits]
    if any(len(c) != length or not re.fullmatch(r"[0-9a-f]+", c) for c in commits):
        raise Unavailable("invalid_commit")
    query = "".join(c + "\n" for c in commits).encode("ascii")
    types = source.run("cat-file", "--batch-check=%(objectname) %(objecttype)", data=query)
    if types.stdout.splitlines() != [(c + " commit").encode("ascii") for c in commits]:
        raise Unavailable("invalid_commit")
    if source.run("merge-base", "--is-ancestor", *commits[:2], ok=(0, 1)).returncode:
        raise Unavailable("base_not_ancestor")

    # Sending tree tips, not commit tips, excludes history, commit messages and
    # unrelated branches. The receiving bare repository has no alternates.
    trees = source.run("rev-parse", *(c + "^{tree}" for c in commits)).stdout.splitlines()
    if len(trees) != 3 or any(len(t) != length or not re.fullmatch(rb"[0-9a-f]+", t) for t in trees):
        raise Unavailable("invalid_git_output")
    local = Git(root, root / "audit.git")
    local.run("init", "--bare", "--template=", b"--object-format=" + fmt)
    with tempfile.TemporaryFile(dir=root) as pack:
        source.run("pack-objects", "--stdout", "--revs", "--missing=error", "--threads=1",
                   data=b"\n".join(trees) + b"\n", stdout=pack)
        pack.seek(0)
        local.run("index-pack", "--stdin", "--strict", stdin=pack)
    local.run("read-tree", trees[2])
    return local, trees


def paths_between(git, before, after):
    raw = git.run("diff-tree", "--no-commit-id", "-r", "--no-renames", "--name-only", "-z",
                  before, after).stdout
    return raw.removesuffix(b"\0").split(b"\0") if raw else []


def rename_origins(git, before, after):
    # With -z each rename is three fields: R<score>, old name, new name.
    raw = git.run("diff-tree", "-r", "--no-commit-id", "--name-status", "-z", "--find-renames",
                  "--diff-filter=R", before, after).stdout
    fields = raw.split(b"\0")[:-1]
    if len(fields) % 3:
        raise Unavailable("invalid_git_output")
    return dict(zip(fields[2::3], fields[1::3]))


def three_way(git, base, source, target, paths):
    # Use exactly the requested base (not the two tips' best common ancestor).
    # A single merge preserves rename and cross-path conflict information.
    result = git.run("merge-tree", "--write-tree", b"--merge-base=" + base, "--name-only",
                     "--no-messages", "-z", target, source, ok=(0, 1))
    merged, *conflicts = result.stdout.removesuffix(b"\0").split(b"\0")
    if not re.fullmatch(rb"[0-9a-f]+", merged) or len(merged) != len(base):
        raise Unavailable("invalid_git_output")
    if bool(result.returncode) != bool(conflicts):
        raise Unavailable("unmapped_merge")
    changed = set(paths_between(git, target, merged))
    conflicts = set(conflicts)
    outside = (changed | conflicts).difference(paths)
    if outside:
        # An edit of A may merge into B when the target moved A to B. Only
        # attribute that outcome when the original has no result of its own.
        origins = rename_origins(git, base, target)
        for new in outside:
            old = origins.get(new)
            if old in paths and old not in changed and old not in conflicts:
                for group in (changed, conflicts):
                    if new in group:
                        group.remove(new)
                        group.add(old)
    return changed, conflicts


def directions(git, patch):
    def check(*flags):
        return not git.run("apply", "--check", "--cached", *flags, data=patch, ok=(0, 1)).returncode

    return check(), check("--reverse")


def inspect_patch(git, base, source, path):
    patch = git.run("diff", "--no-ext-diff", "--no-textconv", "--no-color", "--no-renames",
                    "--binary", "--full-index", base, source, "--", b":(literal)" + path).stdout
    if not patch:
        raise Unavailable("invalid_git_output")
    forward, reverse = directions(git, patch)
    # Whole-file checks matter: separate hunks can match the same text twice.
    # Never split binary, mode-only or compound type-change patches.
    header, *hunks = re.split(rb"(?m)(?=^@@ )", patch)
    units = [(forward, reverse)]
    if len(hunks) > 1 and b"\ndiff --git " not in patch:
        units = [directions(git, header + hunk) for hunk in hunks]
    return {"forward": forward, "reverse": reverse, "patch_units": len(units),
            "forward_units": sum(f for f, _ in units), "reverse_units": sum(r for _, r in units)}


def classify(checks, same_as_base, same_as_source):
    changed = checks["changes_target"]
    if checks["three_way"] == "conflict":
        return "conflict"
    # Exact tree entries disambiguate e.g. mode changes that git apply accepts
    # both ways with a warning. Otherwise don't guess between competing matches.
    if same_as_source and not changed:
        return "already_included"
    if same_as_base and changed:
        return "applicable"
    if checks["forward"] and checks["reverse"]:
        return "uncertain"
    if not changed:
        return "uncertain" if checks["forward"] else "already_included"
    # Two nearby edits can be one diff hunk. If cleanly applying AND undoing
    # the change both alter the target, some but not all of it is present.
    if checks["reverse_three_way"] == "clean" and checks["reverse_changes_target"]:
        return "partially_included"
    if checks["reverse"]:
        return "uncertain"
    if checks["reverse_units"]:
        return "partially_included"
    return "applicable"


STATUSES = ("already_included", "applicable", "partially_included", "conflict", "uncertain")


def report(items, unmapped_changes=0, unmapped_conflicts=0):
    counts = Counter(item["status"] for item in items)
    summary = {status: counts[status] for status in STATUSES}
    summary.update(path_count=len(items), patch_units=sum(i["patch_units"] for i in items),
                   forward_checks=sum(i["forward"] for i in items),
                   reverse_checks=sum(i["reverse"] for i in items),
                   three_way_clean=sum(i["three_way"] == "clean" for i in items),
                   three_way_conflict=counts["conflict"], unmapped_changes=unmapped_changes,
                   unmapped_conflicts=unmapped_conflicts)
    if counts["conflict"] or unmapped_conflicts:
        overall = "conflict"
    elif counts["uncertain"] or unmapped_changes or not items:
        overall = "uncertain"
    elif counts["partially_included"] or (counts["already_included"] and counts["applicable"]):
        overall = "partially_included"
    elif counts["already_included"]:
        overall = "already_included"
    else:
        overall = "applicable"
    return {"status": overall, "summary": summary, "items": items}


def audit(repo, base, source, target):
    if not repo:
        raise Unavailable("invalid_repository")
    repo = Path(repo).resolve(strict=True)
    parent = Path("/tmp").resolve()
    if parent.is_relative_to(repo):
        raise Unavailable("unsafe_temporary_directory")
    with tempfile.TemporaryDirectory(prefix="patch-audit-", dir=parent) as name:
        git, (base, source, target) = snapshot(Path(name), repo, (base, source, target))
        paths = paths_between(git, base, source)
        if not paths:
            raise Unavailable("empty_patch")
        changed, conflicts = three_way(git, base, source, target, paths)
        undone, reverse_conflicts = three_way(git, source, base, target, paths)
        from_base = set(paths_between(git, base, target))
        from_source = set(paths_between(git, source, target))
        items = []
        for position, path in enumerate(paths, 1):
            checks = inspect_patch(git, base, source, path)
            checks.update(position=position, changes_target=path in changed,
                          three_way="conflict" if path in conflicts else "clean",
                          reverse_changes_target=path in undone,
                          reverse_three_way="conflict" if path in reverse_conflicts else "clean")
            checks["status"] = classify(checks, path not in from_base, path not in from_source)
            items.append(checks)
        # Target-side moves can put the merge result outside the source paths.
        # Do not silently call such a patch fully included.
        return report(items, len(changed.difference(paths)), len(conflicts.difference(paths)))


class Parser(argparse.ArgumentParser):
    def error(self, message):
        self.exit(2, '{"error":"invalid_arguments"}\n')


def main():
    parser = Parser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--repo", required=True, help="explicit local repository root")
    for name in ("base", "source", "target"):
        parser.add_argument("--" + name, required=True, help=f"full {name} commit object ID")
    args = parser.parse_args()
    try:
        output = audit(args.repo, args.base, args.source, args.target)
    except Unavailable as exc:
        output = {**report([]), "reason": str(exc)}
    except (OSError, RuntimeError, ValueError):
        output = {**report([]), "reason": "repository_error"}
    print(json.dumps(output, sort_keys=True, separators=(",", ":")))
    return {"conflict": 1, "uncertain": 2}.get(output["status"], 0)


if __name__ == "__main__":
    raise SystemExit(main())
