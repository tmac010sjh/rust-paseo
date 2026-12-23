#!/usr/bin/env python3
"""Offline, read-only preview of individual and ordered --no-ff merges."""

import argparse
from collections import Counter
from dataclasses import dataclass
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile


class Unavailable(Exception):
    """Only fixed reason codes, never Git diagnostics."""


class Git:
    def __init__(self, root, git_dir):
        self.root = root
        self.git_dir = git_dir
        # Do not inherit Git overrides, tracing, global drivers, credential helpers
        # or a caller's index/object paths. Also prohibit promisor lazy fetches.
        self.env = {
            "PATH": os.environ.get("PATH", os.defpath),
            "HOME": str(root), "TMPDIR": str(root), "LC_ALL": "C",
            "GIT_CONFIG_NOSYSTEM": "1", "GIT_CONFIG_GLOBAL": os.devnull,
            "GIT_ATTR_NOSYSTEM": "1", "GIT_ALLOW_PROTOCOL": "",
            "GIT_NO_LAZY_FETCH": "1", "GIT_TERMINAL_PROMPT": "0",
            "GIT_NO_REPLACE_OBJECTS": "1", "GIT_OPTIONAL_LOCKS": "0",
            "GIT_GRAFT_FILE": str(root / "no-grafts"),
            "GIT_AUTHOR_NAME": "Preview", "GIT_COMMITTER_NAME": "Preview",
            "GIT_AUTHOR_EMAIL": "preview@example.invalid",
            "GIT_COMMITTER_EMAIL": "preview@example.invalid",
        }

    def run(self, *args, ok=(0,), stdin=None, stdout=subprocess.PIPE, data=None):
        cmd = ["git", "-c", "core.hooksPath=" + os.devnull, "-c", "core.fsmonitor=false",
               "--git-dir=" + str(self.git_dir), *args]
        try:
            result = subprocess.run(cmd, cwd=self.root, env=self.env, input=data,
                                    stdin=stdin, stdout=stdout, stderr=subprocess.DEVNULL,
                                    timeout=120)
        except (OSError, subprocess.TimeoutExpired):
            raise Unavailable("git_error") from None
        if result.returncode not in ok:
            raise Unavailable("git_error")
        return result

    def resolve(self, refs):
        # One ref read for the batch. Disallow pattern/line metacharacters and
        # require exact byte matches: for-each-ref can also return descendants.
        names = [os.fsencode(ref) for ref in refs]
        requested = {name for name in names if re.fullmatch(
            rb"refs/(heads|tags|remotes)/[^\x00-\x20\x7f~^:?*\[\\]+", name)}
        if not names or names[0] not in requested:
            raise Unavailable("base_unavailable")
        rows = self.run("for-each-ref", "--stdin", "--format=%(objectname) %(refname)",
                        data=b"\n".join(sorted(requested)) + b"\n").stdout
        targets = {}
        for row in rows.splitlines():
            raw, _, name = row.partition(b" ")
            if name in requested:
                targets[name] = oid(raw)
        # Peel annotated tags, reject blobs/trees, and never feed user-provided
        # names to a revision-expression parser (no DWIM or path lookup).
        queries = "".join(value + "^{commit}\n" for value in targets.values())
        types = self.run("cat-file", "--batch-check=%(objectname) %(objecttype)",
                         data=queries.encode("ascii")).stdout.splitlines()
        if len(types) != len(targets):
            raise Unavailable("invalid_git_output")
        commits = {name: oid(row.removesuffix(b" commit"))
                   for name, row in zip(targets, types) if row.endswith(b" commit")}
        return [commits.get(name) for name in names]


def oid(raw):
    value = raw.rstrip(b"\n")
    if not re.fullmatch(rb"(?:[0-9a-f]{40}|[0-9a-f]{64})", value):
        raise Unavailable("invalid_git_output")
    return value.decode("ascii")


def snapshot(root, repo, refs):
    # An explicit git-dir also supports a linked worktree's .git file. Never
    # search parent directories for another repository on a bad input path.
    if not repo.is_dir():
        raise Unavailable("invalid_repository")
    dot_git = repo / ".git"
    source = Git(root, dot_git if dot_git.exists() else repo)
    info = source.run("rev-parse", "--is-shallow-repository", "--show-object-format").stdout
    if info.startswith(b"true\n"):
        raise Unavailable("shallow_history")
    if info not in (b"false\nsha1\n", b"false\nsha256\n"):
        raise Unavailable("unsupported_repository")
    commits = source.resolve(refs)
    if not commits[0]:
        raise Unavailable("base_unavailable")

    # Transfer only the selected histories. No clone, shared files, alternates,
    # source index, or refs. The temporary file keeps large packs out of RAM.
    local = Git(root, root / "preview.git")
    fmt = info.splitlines()[1].decode("ascii")
    local.run("init", "--bare", "--template=", "--object-format=" + fmt)
    tips = "".join(c + "\n" for c in dict.fromkeys(commits) if c)
    with tempfile.TemporaryFile(dir=root) as pack:
        source.run("pack-objects", "--stdout", "--revs", "--missing=error", "--threads=1",
                   data=tips.encode("ascii"), stdout=pack)
        pack.seek(0)
        local.run("index-pack", "--stdin", "--strict", stdin=pack)
    return local, commits


# The -z message records have a stable short type and a separate free-form
# message. Neither paths nor arbitrary strings may cross the report boundary.
KINDS = {
    b"CONFLICT (contents)": "content", b"CONFLICT (content)": "content",
    b"CONFLICT (add/add)": "add/add", b"CONFLICT (binary)": "binary",
    b"CONFLICT (modify/delete)": "modify/delete",
    b"CONFLICT (rename/rename)": "rename/rename",
    b"CONFLICT (rename/delete)": "rename/delete",
}


def conflict(fields):
    # <paths> NUL, then repeated <path count> <paths...> <type> <message>.
    try:
        path_count = fields.index(b"")
        i = path_count + 1
        kinds = set()
        while i < len(fields):
            count = int(fields[i])
            if count < 0 or i + count + 2 >= len(fields):
                raise ValueError
            kind = fields[i + count + 1]
            if kind.startswith(b"CONFLICT"):
                kinds.add(KINDS.get(kind, "other"))
            i += count + 3
    except ValueError:
        raise Unavailable("invalid_git_output") from None
    return {"status": "conflict", "path_count": path_count, "kinds": sorted(kinds or {"other"})}


@dataclass(frozen=True)
class Result:
    report: dict
    # Private intermediate for commit-tree and exact verification, not JSON.
    tree: str | None = None

    @property
    def status(self):
        return self.report["status"]


def unknown(reason):
    return Result({"status": "unknown", "reason": reason})


def merge(git, tip, incoming):
    if not incoming:
        return unknown("candidate_unavailable")
    try:
        base = git.run("merge-base", tip, incoming, ok=(0, 1))
        if base.returncode == 1:
            return unknown("unrelated_histories")
        if oid(base.stdout) == incoming:
            return Result({"status": "already_included"})
        # Let merge-tree compute *all* bases itself (including criss-cross).
        merged = git.run("merge-tree", "--write-tree", "--name-only", "--messages", "-z",
                         tip, incoming, ok=(0, 1))
        fields = merged.stdout.split(b"\0")
        if len(fields) < 3 or fields[-1]:
            raise Unavailable("invalid_git_output")
        tree = oid(fields[0])
        if merged.returncode == 1:
            return Result(conflict(fields[1:-1]))
        return Result({"status": "clean"}, tree)
    except Unavailable as exc:
        return unknown(str(exc))


def ordered(git, commits):
    tip = base = commits[0]
    blocker = None
    for index, incoming in enumerate(commits[1:], 1):
        single = merge(git, base, incoming)
        if blocker is not None:
            cumulative = Result({"status": "blocked", "blocked_by": blocker})
        else:
            cumulative = single if tip == base else merge(git, tip, incoming)
            if cumulative.status == "clean":
                try:
                    tip = oid(git.run("commit-tree", cumulative.tree, "-p", tip,
                                      "-p", incoming, "-m", "preview").stdout)
                except Unavailable as exc:
                    cumulative = unknown(str(exc))
            if cumulative.status in ("conflict", "unknown"):
                blocker = index
        yield single, cumulative


def preview(repo, base, candidates):
    try:
        repo = Path(repo).resolve(strict=True)
        # Never allow a caller's TMPDIR to redirect writes into the source.
        parent = Path("/tmp")
        if parent.is_relative_to(repo):
            raise Unavailable("unsafe_temporary_directory")
        with tempfile.TemporaryDirectory(prefix="merge-preview-", dir=parent) as root:
            git, commits = snapshot(Path(root), repo, [base, *candidates])
            return list(ordered(git, commits))
    except (OSError, RuntimeError, Unavailable) as exc:
        failure = unknown(str(exc) if isinstance(exc, Unavailable) else "repository_error")
        blocked = Result({"status": "blocked", "blocked_by": 1})
        return [(failure, failure if i == 0 else blocked) for i in range(len(candidates))]


def report(results):
    items = [{"position": i, "individual": a.report, "cumulative": b.report}
             for i, (a, b) in enumerate(results, 1)]
    summary = {mode: Counter(item[mode]["status"] for item in items)
               for mode in ("individual", "cumulative")}
    statuses = set(summary["individual"]) | set(summary["cumulative"])
    code = 2 if "unknown" in statuses else 1 if "conflict" in statuses else 0
    return {"items": items, "summary": summary}, code


class Parser(argparse.ArgumentParser):
    def error(self, message):
        self.exit(2, '{"error":"invalid_arguments"}\n')


def main():
    parser = Parser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--repo", required=True, help="local worktree root or bare repository")
    parser.add_argument("--base", required=True, help="full local base ref")
    parser.add_argument("candidates", nargs="+", help="full local refs in merge order")
    args = parser.parse_args()
    output, code = report(preview(args.repo, args.base, args.candidates))
    print(json.dumps(output, sort_keys=True))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
