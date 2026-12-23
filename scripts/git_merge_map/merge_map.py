#!/usr/bin/env python3
"""Map explicitly named local branches or tags against one target, without writing Git state."""

import argparse
import json
import os
import subprocess
import sys
from collections import Counter, defaultdict
from dataclasses import dataclass, field


DIFF = ("diff-tree", "-r", "--no-renames", "--no-ext-diff", "--no-textconv",
        "--no-color", "--ignore-submodules=none", "--submodule=short")


def local_ref(name):
    if name.startswith(("refs/heads/", "refs/tags/")):
        return name
    if not name or name in ("HEAD", "@") or name.startswith(("-", "refs/")):
        raise ValueError(f"expected a local branch or full local tag ref: {name!r}")
    return "refs/heads/" + name


def path_text(raw):
    return raw.decode("utf-8", "surrogateescape")


@dataclass
class Change:
    paths: set = field(default_factory=set)
    binary: bool = False
    patch_id: str = ""

    def key(self):
        # Stable patch IDs ignore whitespace, including in pathnames.
        return (self.patch_id, frozenset(self.paths)) if self.patch_id else None

    def evidence(self, oid, merge):
        item = {"oid": oid, "paths": sorted(self.paths)}
        if merge:
            item["kind"] = "merge"
        elif not self.patch_id:
            reason = "empty" if not self.paths else "binary" if self.binary else "no_patch_id"
            item.update(kind="uncertain", reason=reason)
        else:
            item["patch_id"] = self.patch_id
        return item


class Git:
    def __init__(self, repo):
        if not repo:
            raise ValueError("--repo must be a repository root")
        self.repo = os.path.realpath(repo)
        self.env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
        self.env.update(LC_ALL="C", GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull,
                        GIT_NO_LAZY_FETCH="1", GIT_ALLOW_PROTOCOL="", GIT_TERMINAL_PROMPT="0",
                        GIT_CEILING_DIRECTORIES=os.path.dirname(self.repo), GIT_NO_REPLACE_OBJECTS="1",
                        GIT_GRAFT_FILE=os.devnull, GIT_OPTIONAL_LOCKS="0")
        # --show-prefix alone is empty even in a nested directory of a bare repository.
        bare = self.run("rev-parse", "--is-bare-repository").strip() == b"true"
        root = self.run("rev-parse", "--absolute-git-dir" if bare else "--show-toplevel").removesuffix(b"\n")
        if not os.path.samefile(self.repo, root):
            raise ValueError("--repo must be a repository root")
        self.shallow = self.run("rev-parse", "--is-shallow-repository").strip() == b"true"

    def run(self, *args, data=b"", allow_no_base=False):
        cmd = ["git", "--no-pager", "-c", "core.fsmonitor=false", "-c", "core.hooksPath=" + os.devnull,
               "-c", "advice.graftFileDeprecated=false", *args]
        p = subprocess.run(cmd, cwd=self.repo, env=self.env, input=data, capture_output=True)
        if allow_no_base and p.returncode == 1:
            return b""
        if p.returncode:
            error = p.stderr.decode("utf-8", "replace").strip()
            raise ValueError(f"git {args[0]} failed: {error}")
        return p.stdout

    def resolve(self, names):
        # Exact lookup, no revision syntax or branch/tag DWIM. Peel only the pinned OIDs.
        ids = self.run("show-ref", "--verify", "--hash", "--", *names).splitlines()
        queries = b"".join(oid + b"^{commit}\n" for oid in ids)
        rows = self.run("cat-file", "--batch-check=%(objectname) %(objecttype)", data=queries).splitlines()
        if len(rows) != len(names) or any(not r.endswith(b" commit") for r in rows):
            raise ValueError("all refs must point to commits")
        return [row.split()[0].decode("ascii") for row in rows]

    def name_set(self, *oids):
        data = self.run(*DIFF, "--name-only", "-z", "--no-commit-id", "--root", "-m", *oids, "--")
        return {path_text(p) for p in data.split(b"\0") if p}

    def read_changes(self, specs, merges):
        """Batch ordinary OIDs, or an explicit 'tip base' pair for a cumulative diff."""
        if not specs:
            return {}
        changes = {oid: Change() for oid in specs}
        stats = self.run(*DIFF, "--root", "-m", "--numstat", "-z", "--stdin",
                         data="".join(specs.values()).encode("ascii"))
        # With -z and no rename folding, headers are bare OIDs and records are
        # added TAB deleted TAB path NUL. A merge can have one header per parent.
        for record in stats.split(b"\0"):
            if not record:
                continue
            if b"\t" not in record:
                change = changes[record.decode("ascii")]
            else:
                added, _, path = record.split(b"\t", 2)
                change.paths.add(path_text(path))
                change.binary |= added == b"-"

        rows = [specs[oid] for oid, c in changes.items() if oid not in merges and c.paths and not c.binary]
        # Limit the patch text held at once, especially for long shared target histories.
        for start in range(0, len(rows), 32):
            patches = self.run(*DIFF, "--root", "--stdin", "-p", "--full-index", "--diff-algorithm=myers",
                               data="".join(rows[start:start + 32]).encode("ascii"))
            for line in self.run("patch-id", "--stable", data=patches).decode("ascii").splitlines():
                patch_id, oid = line.split()
                changes[oid].patch_id = patch_id
        return changes

    def commits_since(self, base, tip):
        """Return OID -> is_merge, in topological order."""
        if base == tip:
            return {}
        rows = self.run("rev-list", "--topo-order", "--parents", tip, "^" + base, "--")
        commits = {}
        for row in rows.decode("ascii").splitlines():
            oid, *parents = row.split()
            commits[oid] = len(parents) > 1
        return commits


@dataclass
class History:
    source: str
    bases: list
    left: dict = field(default_factory=dict)
    right: dict = field(default_factory=dict)


def collect(git, target, sources):
    """Plan all ranges before extracting patches, including single-commit branches."""
    histories, target_ranges, commits, net_specs = {}, {}, {}, {}
    for source in dict.fromkeys(sources):
        bases = []
        if not git.shallow:
            raw = git.run("merge-base", "--all", source, target, allow_no_base=True)
            bases = sorted(raw.decode("ascii").splitlines())
        history = History(source, bases)
        histories[source] = history
        if len(bases) != 1 or source == bases[0]:
            continue
        # With one best base, the symmetric difference is exactly these two
        # ranges. Sources forked at the same base share one target traversal.
        base = bases[0]
        if base not in target_ranges:
            target_ranges[base] = git.commits_since(base, target)
            commits.update(target_ranges[base])
        history.right = target_ranges[base]
        history.left = git.commits_since(base, source)
        commits.update(history.left)
        if len(history.left) > 1:
            net_specs[source] = f"{source} {base}\n"
    merges = {oid for oid, merge in commits.items() if merge}
    changes = git.read_changes({oid: oid + "\n" for oid in commits}, merges)
    return histories, changes, git.read_changes(net_specs, set())


def compare(git, target, history, changes, net):
    source, bases = history.source, history.bases
    report = {"oid": source, "relation": "unknown", "delivery": "unknown", "merge_bases": bases,
              "commits": [], "uncertainties": []}
    warnings = report["uncertainties"]
    if git.shallow:
        warnings.append("shallow_history")
        return report
    if len(bases) != 1:
        warnings.append("multiple_merge_bases" if bases else "unrelated_histories")
        return report
    base = bases[0]
    if source == base:
        # No source-only history. Do not invent a fork point or equate ancestry with retention.
        paths = git.name_set(source)
        differences = paths & git.name_set(source, target)
        report.update(relation="ancestor", ancestor_tip_paths=sorted(paths), tip_differences=sorted(differences))
        if differences:
            warnings.append("ancestor_tip_changed")
        return report

    report["relation"] = "ahead" if target == base else "diverged"
    left, right = history.left, history.right
    target_index = defaultdict(list)
    target_paths = set()
    exceptional = []
    for oid, merge in right.items():
        change = changes[oid]
        target_paths.update(change.paths)
        if change.patch_id:
            target_index[change.key()].append(oid)
        else:
            exceptional.append(change.evidence(oid, merge))
    report["target_only"] = {"count": len(right), "exceptions": exceptional}

    paths, matched = set(), set()
    for oid, merge in left.items():
        change = changes[oid]
        paths.update(change.paths)
        item = change.evidence(oid, merge)
        if change.patch_id:
            hits = sorted(target_index.get(change.key(), []))
            item.update(kind="patch_candidate" if hits else "unique", target_matches=hits)
            if hits:
                matched.update(change.paths)
        report["commits"].append(item)

    counts = Counter(item["kind"] for item in report["commits"])
    differences = paths & git.name_set(source, target)
    report.update(counts=counts, source_paths=sorted(paths), overlap_with_target=sorted(paths & target_paths),
                  tip_differences=sorted(differences))
    if counts["merge"]:
        warnings.append("source_merge")
    if counts["uncertain"]:
        warnings.append("source_uncertain")
    if any(paths.intersection(item["paths"]) for item in exceptional):
        warnings.append("target_exception_overlap")
    if matched & differences:
        warnings.append("patch_candidate_tip_changed")
    if counts["unique"] and not differences:
        warnings.append("same_tip_without_matching_patch")
    if net is not None:
        if not net.paths:
            warnings.append("empty_net_change")
        elif counts["unique"] and net.key() in target_index:
            # A many-to-one match is not evidence for any individual commit.
            report["squash_candidates"] = sorted(target_index[net.key()])
            warnings.append("possible_squash")
    return report


def analyze(repo, target, sources):
    target = local_ref(target)
    sources = sorted(local_ref(name) for name in sources)
    if len(sources) != len(set(sources)):
        raise ValueError("duplicate source ref")
    git = Git(repo)
    target_oid, *oids = git.resolve([target, *sources])
    git.env["GIT_ATTR_SOURCE"] = target_oid
    histories, changes, nets = collect(git, target_oid, oids)
    reports, owners = [], defaultdict(list)
    for name, oid in zip(sources, oids):
        report = compare(git, target_oid, histories[oid], changes, nets.get(oid))
        report["ref"] = name
        reports.append(report)
        for path in report.get("source_paths", []):
            owners[path].append(name)
    return {"target": {"ref": target, "oid": target_oid}, "sources": reports,
            "shared_paths": {path: refs for path, refs in owners.items() if len(refs) > 1}}


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--repo", required=True, help="local repository root")
    parser.add_argument("--target", required=True, help="target branch or full tag ref")
    parser.add_argument("sources", nargs="+", help="source branches or full tag refs")
    args = parser.parse_args()
    try:
        report = analyze(args.repo, args.target, args.sources)
    except (OSError, ValueError) as error:
        parser.error(str(error))
    json.dump(report, sys.stdout, sort_keys=True, indent=2)
    print()


if __name__ == "__main__":
    main()
