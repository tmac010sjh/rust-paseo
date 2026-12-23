#!/usr/bin/env python3
"""Real Git acceptance test for rp-6o. Only ephemeral repositories are used."""

from collections import Counter
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile

import preview


PRIVATE = "private-fixture"
BASE = f"refs/heads/{PRIVATE}-base"
SCRIPT = Path(__file__).resolve().with_name("preview.py")


def head(name):
    return f"refs/heads/{PRIVATE}-{name}"


def environment(root):
    return {
        "PATH": os.environ.get("PATH", os.defpath), "HOME": str(root), "TMPDIR": str(root),
        "LC_ALL": "C", "GIT_CONFIG_NOSYSTEM": "1", "GIT_ALLOW_PROTOCOL": "",
        "GIT_AUTHOR_NAME": PRIVATE, "GIT_COMMITTER_NAME": PRIVATE,
        "GIT_AUTHOR_EMAIL": PRIVATE + "@example.invalid",
        "GIT_COMMITTER_EMAIL": PRIVATE + "@example.invalid",
    }


def git(repo, *args, ok=(0,), data=None):
    result = subprocess.run(["git", *args], cwd=repo, env=environment(repo.parent),
                            capture_output=True, timeout=30, input=data)
    assert result.returncode in ok, (args[0], result.returncode)
    return result


def write_commit(repo, changes):
    for name, data in changes.items():
        if data is None:
            (repo / name).unlink()
        else:
            (repo / name).write_text(data, encoding="utf-8")
    git(repo, "add", "-A")
    git(repo, "commit", "-qm", PRIVATE)


def fixture(repo):
    repo.mkdir()
    git(repo, "init", "--template=", "-q", "-b", PRIVATE + "-ancestor")
    shared = PRIVATE + " 多段.txt"
    old = PRIVATE + " old"
    deleted = PRIVATE + "\nremoved\tfile"
    clash = PRIVATE + ".merge"
    ordered = PRIVATE + ".order"
    text = "".join(f"{PRIVATE} line {n}\n" for n in range(80))
    write_commit(repo, {shared: text, old: "original\n" + text, deleted: "remove me\n",
                        clash: "original\n", ordered: "original\n",
                        ".gitattributes": "*.merge merge=sentinel\n"})

    def branch(name, changes, parent="ancestor"):
        git(repo, "switch", "-qc", PRIVATE + "-" + name, head(parent))
        write_commit(repo, changes)
        return head(name)

    branch("base", {shared: text.replace("line 10\n", "early\n"), old: None,
                    PRIVATE + " new": "original\n" + text, deleted: "edited\n", clash: "base\n"})
    safe = [head("ancestor"),
            branch("far", {shared: text.replace("line 70\n", "late\n")}),
            branch("rename-edit", {old: "edited\n" + text}),
            branch("first", {ordered: "first\n"}),
            branch("child", {ordered: "child\n"}, "first")]
    tail = [branch("rival", {ordered: "rival\n"}),
            branch("rename", {old: None, PRIVATE + " elsewhere": "original\n" + text}),
            branch("delete", {deleted: None}),
            branch("clash", {clash: "topic\n"}),
            branch("reconciled", {clash: "base\n", PRIVATE + " extra": "yes\n"}, "clash")]
    git(repo, "switch", "-q", "--orphan", PRIVATE + "-unrelated")
    write_commit(repo, {PRIVATE + " orphan": "new history\n"})
    tail.append(head("unrelated"))
    # Materialize all independent file additions in one real Git import.
    imports = []
    while len(safe) + len(tail) < 100:
        name = f"topic-{len(safe)}"
        safe.append(head(name))
        imports.append(f"commit {head(name)}\ncommitter {PRIVATE} <test@example.invalid> now\n"
                       f"data 0\nfrom {head('ancestor')}\nM 100644 inline {PRIVATE}{name}\n"
                       f"data {len(name)}\n{name}\n\n")
    git(repo, "fast-import", "--quiet", "--date-format=now", data="".join(imports).encode())
    git(repo, "switch", "-q", PRIVATE + "-base")
    git(repo, "tag", "-a", PRIVATE, "-m", PRIVATE, head("far"))
    blob = git(repo, "rev-parse", "HEAD:" + clash).stdout.strip().decode()
    git(repo, "tag", PRIVATE + "-blob", blob)
    git(repo, "update-ref", "refs/remotes/fixture/" + PRIVATE, head("first"))
    git(repo, "pack-refs", "--all")
    heads = git(repo, "for-each-ref", "--format=%(refname)", "refs/heads/").stdout
    assert set(heads.decode().splitlines()) == {BASE, *safe, *tail}
    assert len(set(safe + tail)) == 100
    return safe + tail


def arm_sentinels(repo, marker):
    # Dirty index, worktree and untracked data must not participate in previews.
    (repo / (PRIVATE + ".order")).write_text("staged\n")
    git(repo, "add", "-A")
    (repo / (PRIVATE + ".merge")).write_text("dirty\n")
    (repo / PRIVATE).write_text("untracked\n")
    hooks = repo / ".git" / "hooks"
    hooks.mkdir(exist_ok=True)
    for name in ("reference-transaction", "post-checkout", "pre-merge-commit", "driver"):
        path = hooks / name
        path.write_text(f"#!/bin/sh\ntouch '{marker}'\nexit 1\n")
        path.chmod(0o700)
    git(repo, "config", "merge.sentinel.driver", str(hooks / "driver"))
    git(repo, "config", "core.hooksPath", str(hooks))


def inventory(repo):
    # Include directory mtimes (also catches transient lock files), contents,
    # staged data, reflogs, packed refs, config, loose objects and packs.
    return {p.relative_to(repo): (p.stat().st_mtime_ns, p.stat().st_mode,
                                  sha256(p.read_bytes()).digest() if p.is_file() else None)
            for p in [repo, *repo.rglob("*")]}


def cli(repo, refs, code, base=BASE):
    env = environment(repo.parent)
    # Even a caller explicitly routing Git writes into the source cannot make
    # preview use that index/object directory or trace private diagnostics.
    env.update(GIT_DIR=str(repo / ".git"), GIT_INDEX_FILE=str(repo / ".git/index"),
               GIT_OBJECT_DIRECTORY=str(repo / ".git/objects"),
               GIT_TRACE=str(repo.parent / "sentinel"), TMPDIR=str(repo))
    proc = subprocess.run([sys.executable, "-B", str(SCRIPT), "--repo", str(repo),
                           "--base", base, *refs], env=env, cwd=repo.parent,
                          capture_output=True, timeout=120)
    assert proc.returncode == code, ("CLI exit", proc.returncode, code)
    assert PRIVATE.encode() not in proc.stdout + proc.stderr
    assert str(repo.parent).encode() not in proc.stdout + proc.stderr
    assert not re.search(rb"refs/|[0-9a-f]{40}", proc.stdout + proc.stderr)
    assert not proc.stderr
    result = json.loads(proc.stdout)
    assert [v["position"] for v in result["items"]] == list(range(1, len(refs) + 1))
    return result


def actual(repo, ref, before):
    result = git(repo, "merge", "--no-ff", "--no-edit", "-m", PRIVATE, ref, ok=(0, 1, 128))
    if result.returncode == 128:
        assert b"unrelated histories" in result.stderr
        return "unknown", None, before
    if result.returncode == 1:
        paths = git(repo, "diff", "--name-only", "--diff-filter=U", "-z").stdout
        assert paths
        git(repo, "merge", "--abort")
        return "conflict", paths.count(b"\0"), before
    after, tree = git(repo, "log", "-1", "--format=%H %T").stdout.split()
    if before == after:
        return "already_included", None, before
    return "clean", tree.decode(), after


def compare(source, oracle, refs, code, counts):
    # Run both the public command and the implementation with private trees.
    # The oracle uses real checkout/index/merge commits, not merge-tree.
    rows = preview.preview(source, BASE, refs)
    output = cli(source, refs, code)
    assert (output, code) == preview.report(rows)
    base = git(oracle, "rev-parse", BASE).stdout.strip()
    for lane in (0, 1):
        tip = base
        blocker = None
        for i, (ref, row) in enumerate(zip(refs, rows, strict=True), 1):
            prediction = row[lane]
            if blocker:
                assert prediction.report == {"status": "blocked", "blocked_by": blocker}
                counts["blocked_checked"] += 1
                continue
            if not lane or i == 1:
                git(oracle, "switch", "-q", "--detach", BASE)
                tip = base
            status, detail, tip = actual(oracle, ref, tip)
            assert prediction.status == status, (lane, i, status, prediction.status)
            counts["cumulative_merges" if lane else "individual_merges"] += 1
            if status == "clean":
                assert prediction.tree == detail, ("tree mismatch", lane, i)
                counts["matching_trees"] += 1
            if status == "conflict":
                assert prediction.report["path_count"] == detail
                counts["matching_conflicts"] += 1
            if lane and status in ("conflict", "unknown"):
                blocker = i
    return output["items"]


def check_inputs(source, linked, root):
    tag = "refs/tags/" + PRIVATE
    remote = "refs/remotes/fixture/" + PRIVATE
    refs = [tag, remote, head("first"), head("far"), BASE]
    rows = cli(linked, refs, 0)["items"]
    assert [r["cumulative"]["status"] for r in rows] == ["clean"] * 2 + ["already_included"] * 3
    bad = ["HEAD", PRIVATE, head("absent"), BASE + "~1", BASE + "^{commit}", BASE + "@{1}",
           head("*"), "refs/heads/../tags/" + PRIVATE, tag + "-blob", "file:///" + PRIVATE]
    rows = cli(source, [*bad, head("far")], 2)["items"]
    assert all(r["individual"]["status"] == "unknown" for r in rows[:-1])
    assert rows[-1]["individual"]["status"] == "clean"
    assert all(r["cumulative"].get("blocked_by") == 1 for r in rows[1:])
    assert cli(source, refs, 2, "HEAD")["items"][0]["individual"]["reason"] == "base_unavailable"
    cli(source / ".git/hooks", refs, 2)  # no parent discovery
    bare = root / "bare.git"
    shutil.copytree(source / ".git", bare)
    git(bare, "config", "core.bare", "true")
    cli(bare, refs, 0)
    (bare / "shallow").write_bytes(git(source, "rev-parse", BASE).stdout)
    assert cli(bare, refs, 2)["items"][0]["individual"]["reason"] == "shallow_history"


def check_offline_snapshot(root):
    # The promisor is a complete *local* copy, so even a regression could not
    # contact an external server. Missing data must not be fetched or repaired.
    source = root / (PRIVATE + "-sha256")
    source.mkdir()
    git(source, "init", "-q", "--template=", "--object-format=sha256", "-b", PRIVATE + "-base")
    write_commit(source, {PRIVATE: "base\n"})
    git(source, "switch", "-qc", PRIVATE + "-topic")
    write_commit(source, {PRIVATE: "topic\n"})
    remote = root / "complete"
    shutil.copytree(source, remote)
    git(source, "config", "remote.origin.url", str(remote))
    git(source, "config", "remote.origin.promisor", "true")
    topic = head("topic")
    cli(source, [topic], 0)
    with tempfile.TemporaryDirectory(dir=root) as scratch:
        local, commits = preview.snapshot(Path(scratch), source, [BASE, topic])
        assert not (local.git_dir / "objects/info/alternates").exists()
        blob = git(source, "rev-parse", "HEAD:" + PRIVATE).stdout.decode().strip()
        (source / ".git/objects" / blob[:2] / blob[2:]).rename(root / "withheld")
        before = inventory(source)
        # A snapshot made before withholding the blob is self-contained.
        local.run("fsck", "--full", "--no-reflogs", *commits)
        assert next(preview.ordered(local, commits))[1].status == "clean"
        assert not local.run("for-each-ref").stdout
        assert cli(source, [topic], 2)["items"][0]["individual"]["status"] == "unknown"
        assert inventory(source) == before


def verify(root):
    source, oracle, linked = (root / (PRIVATE + name) for name in ("-source", "-oracle", "-linked"))
    refs = fixture(source)
    shutil.copytree(source, oracle)  # no linked worktree, hardlinks, fetches or shared objects
    git(source, "worktree", "add", "-q", "--detach", str(linked), BASE)
    marker = root / "sentinel"
    arm_sentinels(source, marker)
    before = inventory(source), inventory(linked)
    counts = Counter()
    rows = compare(source, oracle, refs, 2, counts)
    assert rows[1]["individual"]["status"] == rows[2]["individual"]["status"] == "clean"
    assert rows[-6]["individual"]["status"] == "clean"
    assert rows[-6]["cumulative"]["kinds"] == ["content"]
    assert rows[-5]["individual"]["kinds"] == ["rename/rename"]
    assert rows[-4]["individual"]["kinds"] == ["modify/delete"]
    assert rows[-1]["individual"]["reason"] == "unrelated_histories"
    # Reversing these commits changes a blocked tail into an included ancestor.
    pair = [head("clash"), head("reconciled")]
    forward = compare(source, oracle, pair, 1, counts)
    reverse = compare(source, oracle, pair[::-1], 1, counts)
    assert [v["cumulative"]["status"] for v in forward] == ["conflict", "blocked"]
    assert [v["cumulative"]["status"] for v in reverse] == ["clean", "already_included"]
    compare(source, oracle, [head(x) for x in ("child", "first", "child", "rename-edit")], 0, counts)
    compare(source, oracle, [head("unrelated"), head("far")], 2, counts)
    check_inputs(source, linked, root)
    check_offline_snapshot(root)
    assert not marker.exists()
    assert before == (inventory(source), inventory(linked)), "source changed"
    return {"ok": True, "candidate_branches": len(refs), "source_unchanged": True,
            "independent_objects": True, "missing_object": "unknown", **counts}


def main():
    created = []

    def watch(event, args):
        if event == "tempfile.mkdtemp":
            created.append(Path(args[0]))

    with tempfile.TemporaryDirectory(prefix="rp6o-test-", dir="/tmp") as scratch:
        sys.addaudithook(watch)
        result = verify(Path(scratch))
        assert created and all(not p.exists() for p in created), "preview scratch not cleaned"
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
