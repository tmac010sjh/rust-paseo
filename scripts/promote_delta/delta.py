#!/usr/bin/env python3
"""Compare synthetic promotion failures to pinned local refs, without promoting anything."""

from functools import cache
import json
from pathlib import Path
import re
import sys
import tempfile

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from git_merge_map import merge_map
from patch_audit import audit


def unique_object(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("duplicate key")
    return obj


def read_ledger(path):
    ledger = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=unique_object)
    if not isinstance(ledger, dict) or ledger.keys() != {
            "integration_ref", "main_ref", "exclude_paths", "failures"}:
        raise ValueError("invalid ledger")
    paths = ledger["exclude_paths"]
    if not isinstance(paths, list) or any(
        not isinstance(p, str) or "\0" in p or
        any(part in ("", ".", "..") for part in p.removesuffix("/").split("/"))
        for p in paths
    ) or len(set(paths)) != len(paths):
        raise ValueError("invalid exclusions")
    rows = ledger["failures"]
    if not isinstance(rows, list) or not rows:
        raise ValueError("missing failures")
    seen = set()
    for row in rows:
        if (not isinstance(row, dict) or row.keys() != {"id", "source_ref", "failed_sha", "base_sha"}
                or not all(isinstance(v, str) for v in row.values())
                or not re.fullmatch(r"[a-zA-Z0-9_.-]+", row["id"]) or row["id"] in seen):
            raise ValueError("invalid failure")
        seen.add(row["id"])
    return ledger


def insufficient(reason):
    return {"status": "insufficient_evidence", "reason": reason}


def evidence(check, *args):
    # merge_map reports failed Git reads as ValueError (including raw stderr).
    # Keep failures local to this comparison; never substitute an empty diff.
    try:
        return check(*args)
    except ValueError:
        return insufficient("git_error")


class Scope:
    def __init__(self, paths):
        self.dirs = tuple(p for p in paths if p.endswith("/"))
        self.files = set(paths).difference(self.dirs)

    def excludes(self, path):
        return path in self.files or path.startswith(self.dirs)

    def split(self, paths):
        excluded = {p for p in paths if self.excludes(p)}
        return sorted(paths - excluded), sorted(excluded)

    def project(self, git, tree):
        # Run only in patch_audit's disposable bare repository. Filtering *after*
        # merge would let a private conflict or rename affect the public patch.
        if not self.dirs and not self.files:
            return tree
        entries = git.run("ls-tree", "-rz", tree).stdout.split(b"\0")
        kept = [entry for entry in entries if entry and not self.excludes(
            merge_map.path_text(entry.split(b"\t", 1)[1]))]
        if len(kept) == len(entries) - 1:
            return tree
        git.run("read-tree", "--empty")
        git.run("update-index", "-z", "--index-info", data=b"".join(e + b"\0" for e in kept))
        return git.run("write-tree").stdout.strip()


def public_patch(git, trees, scope, expected):
    base, source, target = (scope.project(git, t) for t in trees)
    git.run("read-tree", target)
    paths = audit.paths_between(git, base, source)
    if sorted(map(merge_map.path_text, paths)) != expected:
        raise audit.Unavailable("projection_mismatch")
    changed, conflicts = audit.three_way(git, base, source, target, paths)
    undone, reverse_conflicts = audit.three_way(git, source, base, target, paths)
    from_base = set(audit.paths_between(git, base, target))
    from_source = set(audit.paths_between(git, source, target))
    # three_way maps target-side moves back to the original patch paths. Keep
    # the actual destination too so a reviewer can find the conflict there.
    moves = {old: new for new, old in audit.rename_origins(git, base, target).items()}
    items = []
    for path in paths:
        checks = audit.inspect_patch(git, base, source, path)
        if path in moves:
            checks["target_path"] = merge_map.path_text(moves[path])
        checks.update(path=merge_map.path_text(path), same_as_base=path not in from_base,
                      same_as_source=path not in from_source, changes_target=path in changed,
                      three_way="conflict" if path in conflicts else "clean",
                      reverse_changes_target=path in undone,
                      reverse_three_way="conflict" if path in reverse_conflicts else "clean")
        checks["status"] = audit.classify(checks, checks["same_as_base"], checks["same_as_source"])
        items.append(checks)
    outside = (changed | conflicts | undone | reverse_conflicts).difference(paths)
    if outside:
        return {**insufficient("unmapped_merge"), "items": items,
                "unmapped_paths": sorted(map(merge_map.path_text, outside))}
    status = audit.report(items)["status"]
    if status == "uncertain":
        return {**insufficient("ambiguous_patch"), "items": items}
    return {"status": status, "items": items}


class Review:
    def __init__(self, repo, root, ledger):
        self.repo, self.root = repo, root
        self.git = merge_map.Git(repo)
        self.git.env.update(HOME=str(root), TMPDIR=str(root), GIT_ATTR_NOSYSTEM="1")
        self.length = {b"sha1": 40, b"sha256": 64}[self.git.run("rev-parse", "--show-object-format").strip()]
        self.scope = Scope(ledger["exclude_paths"])
        self.refs = {}
        self.targets = {name: self.pin(ledger[name + "_ref"]) for name in ("integration", "main")}
        self.sources = [self.pin(row["source_ref"]) for row in ledger["failures"]]

    def pin(self, name):
        if not isinstance(name, str):
            raise ValueError("invalid ref")
        ref = merge_map.local_ref(name)
        if ref not in self.refs:
            self.git.run("check-ref-format", ref)
            try:
                sha, = self.git.resolve([ref])
            except ValueError:
                sha = None
            self.refs[ref] = {"ref": ref, "sha": sha}
        return self.refs[ref]

    @cache
    def commit(self, value):
        oid = value.lower()
        if len(oid) != self.length or not re.fullmatch("[0-9a-f]+", oid):
            return None
        try:
            raw = self.git.run("cat-file", "--batch-check=%(objectname) %(objecttype)",
                               data=(oid + "\n").encode())
        except ValueError:
            return None
        return oid if raw == (oid + " commit\n").encode() else None

    @cache
    def bases(self, left, right):
        raw = self.git.run("merge-base", "--all", left, right, allow_no_base=True)
        return sorted(raw.decode("ascii").splitlines())

    @cache
    def paths(self, left, right):
        return self.git.name_set(left, right)

    def differences(self, left, right, touched=None):
        paths = self.paths(left, right)
        public, filtered = self.scope.split(paths if touched is None else paths & touched)
        return {"public_differences": public, "excluded_differences": filtered}

    def source_delta(self, failed, current):
        if not failed or not current or self.git.shallow:
            return insufficient("missing_source_or_history")
        bases = self.bases(failed, current)
        if failed == current:
            status = "unchanged"
        elif bases == [failed]:
            status = "source_advanced"
        elif bases == [current]:
            status = "source_rewound"
        else:
            status = "source_rewritten"
        return {"status": status, **self.differences(failed, current)}

    @cache
    def history(self, source, target):
        # Historical patch IDs are clues only. In particular, merge_map's
        # ancestor_tip_paths do not cover the entire failed promotion window.
        self.git.env["GIT_ATTR_SOURCE"] = target
        try:
            histories, changes, nets = merge_map.collect(self.git, target, [source])
            item = merge_map.compare(self.git, target, histories[source], changes, nets.get(source))
        finally:
            del self.git.env["GIT_ATTR_SOURCE"]
        return {"relation": item["relation"], "merge_bases": item["merge_bases"],
                "patch_candidates": {c["oid"]: c["target_matches"] for c in item["commits"]
                                     if c["kind"] == "patch_candidate"}}

    @cache
    def compare(self, base, source, target):
        if not target:
            return insufficient("missing_target_ref")
        if self.bases(base, target) != [base]:
            return insufficient("base_not_target_ancestor")
        paths = self.paths(base, source)
        public, _ = self.scope.split(paths)
        diff, filtered = self.scope.split(paths & self.paths(source, target))
        result = {"tip_differences": diff, "excluded_differences": filtered,
                  "history": self.history(source, target)}
        if not public:
            return {**result, **insufficient("empty_public_patch")}
        try:
            with tempfile.TemporaryDirectory(dir=self.root) as name:
                git, trees = audit.snapshot(Path(name), self.repo, (base, source, target))
                patch = public_patch(git, trees, self.scope, public)
        except audit.Unavailable as exc:
            return {**result, **insufficient(str(exc))}
        if patch["status"] == "already_included":
            direct = result["history"]["relation"] == "ancestor" and not diff and not filtered
            patch["status"] = "directly_included" if direct else "public_equivalent"
        elif patch["status"] == "conflict":
            patch["status"] = "still_conflicting"
        return {**result, **patch}

    def source_paths(self, base, source):
        if self.git.shallow:
            return insufficient("shallow_history")
        if not base or not source:
            return insufficient("missing_base" if not base else "missing_source")
        if self.bases(base, source) != [base]:
            return insufficient("base_not_source_ancestor")
        public, filtered = self.scope.split(self.paths(base, source))
        return {"public_paths": public, "excluded_paths": filtered}

    def version(self, base, source):
        result = evidence(self.source_paths, base, source)
        if "reason" in result:
            return {name: result for name in self.targets}
        for label, target in self.targets.items():
            result[label] = evidence(self.compare, base, source, target["sha"])
        return result

    def failure(self, row, current):
        base, failed = self.commit(row["base_sha"]), self.commit(row["failed_sha"])
        result = {"id": row["id"], "base_sha": base,
                  "source_delta": evidence(self.source_delta, failed, current["sha"]),
                  "failed": {"sha": failed, **self.version(base, failed)},
                  "current": {**current, **self.version(base, current["sha"])}}
        left, right = (self.targets[k]["sha"] for k in ("integration", "main"))
        if left and right and all("public_paths" in result[v] for v in ("failed", "current")):
            touched = self.paths(base, failed) | self.paths(base, current["sha"])
            result["integration_main_delta"] = evidence(self.differences, left, right, touched)
        else:
            result["integration_main_delta"] = insufficient("incomplete_scope")
        return result


def analyze(repo, ledger):
    repo = repo.resolve(strict=True)
    tmp = Path("/tmp").resolve()
    if tmp.is_relative_to(repo):
        raise ValueError("unsafe temporary directory")
    with tempfile.TemporaryDirectory(prefix="promote-delta-", dir=tmp) as name:
        review = Review(repo, Path(name), ledger)
        failures = [review.failure(row, cur) for row, cur in zip(ledger["failures"], review.sources)]
        return {**review.targets, "exclude_paths": ledger["exclude_paths"], "failures": failures}


def main():
    parser = audit.Parser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--repo", required=True)
    parser.add_argument("--ledger", type=Path, required=True)
    args = parser.parse_args()
    if not args.repo:
        parser.error("missing repository")
    try:
        report = analyze(Path(args.repo), read_ledger(args.ledger))
    except (ValueError, OSError, RecursionError):
        print('{"error":"invalid_input_or_repository"}')
        return 2
    print(json.dumps(report, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
