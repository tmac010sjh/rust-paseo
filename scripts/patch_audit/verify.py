#!/usr/bin/env python3
"""Real-Git acceptance for the redacted patch audit; uses temporary repositories only."""

from hashlib import sha256
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile

import audit


SCRIPT = Path(__file__).resolve().with_name("audit.py")
PRIVATE = "patch-audit-private-fixture"
OLD = PRIVATE + " old name.txt"
NEW = PRIVATE + " renamed name.txt"
PARTIAL = PRIVATE + " multi-hunk.txt"
FLAT = PRIVATE + " flat.txt"
CLASH = PRIVATE + " conflict.txt"


def env(home):
    return {
        "PATH": os.environ.get("PATH", os.defpath), "HOME": str(home),
        "TMPDIR": str(home), "LC_ALL": "C", "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_AUTHOR_NAME": "fixture", "GIT_COMMITTER_NAME": "fixture",
        "GIT_AUTHOR_EMAIL": "fixture@example.invalid",
        "GIT_COMMITTER_EMAIL": "fixture@example.invalid",
    }


def git(repo, home, *args, data=None, ok=(0,)):
    result = subprocess.run(["git", *args], cwd=repo, env=env(home), input=data,
                            capture_output=True, timeout=30)
    assert result.returncode in ok, (args[0], result.returncode)
    return result.stdout.decode("utf-8", "replace").strip()


def put(repo, changes):
    for name, content in changes.items():
        path = repo / name
        if content is None:
            path.unlink()
        else:
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(content, encoding="utf-8")
    git(repo, repo.parent, "add", "-A")
    git(repo, repo.parent, "commit", "-qm", PRIVATE)
    return git(repo, repo.parent, "rev-parse", "HEAD")


def fixture(home):
    repo = home / "repo"
    repo.mkdir()
    git(repo, home, "init", "--template=", "-q", "-b", "base")
    lines = [f"{PRIVATE} line {i:03}\n" for i in range(100)]
    initial = {
        FLAT: "base flat\n", OLD: "old path content\n", PARTIAL: "".join(lines),
        CLASH: "base conflict line\n", ".gitattributes": "*.txt merge=sentinel\n",
    }
    base = put(repo, initial)

    # Source has a flattened-equivalent file change, a rename, two far-apart
    # hunks in one file and one intentionally conflicting content edit.
    git(repo, home, "switch", "-qc", "source", base)
    (repo / OLD).rename(repo / NEW)
    put(repo, {FLAT: "flattened source content\n"})
    changed = lines.copy()
    changed[10] = "source included hunk\n"
    changed[80] = "source pending hunk\n"
    source = put(repo, {PARTIAL: "".join(changed), CLASH: "source conflict line\n"})

    # Squash both source commits into one. Identical one-commit fixtures could
    # accidentally have the same OID when produced during the same second.
    git(repo, home, "switch", "-qc", "flat-target", base)
    git(repo, home, "merge", "--squash", source)
    flat_target = put(repo, {})
    assert git(repo, home, "merge-base", source, flat_target) == base
    assert git(repo, home, "rev-parse", source + "^{tree}") == git(
        repo, home, "rev-parse", flat_target + "^{tree}")

    # Only the first hunk of the two-hunk file is already present. Other source
    # paths are independently present except the conflict file, which is base.
    git(repo, home, "switch", "-qc", "partial-target", base)
    (repo / OLD).rename(repo / NEW)
    changed_partial = lines.copy()
    changed_partial[10] = "source included hunk\n"
    put(repo, {
        FLAT: "flattened source content\n", PARTIAL: "".join(changed_partial),
    })
    partial_target = git(repo, home, "rev-parse", "HEAD")

    # Keep the patch overlaps the same but change the exact conflict line.
    git(repo, home, "switch", "-qc", "conflict-target", partial_target)
    put(repo, {CLASH: "target conflicting line\n"})
    conflict_target = git(repo, home, "rev-parse", "HEAD")

    # Caller-owned dirty index/worktree/untracked state must be ignored and kept.
    (repo / FLAT).write_text("staged private fixture\n", encoding="utf-8")
    git(repo, home, "add", FLAT)
    (repo / FLAT).write_text("dirty private fixture\n", encoding="utf-8")
    (repo / (PRIVATE + " untracked")).write_text("untracked fixture\n", encoding="utf-8")
    driver = repo / ".git" / "sentinel"
    driver.write_text(f"#!/bin/sh\ntouch '{home / 'sentinel'}'\nexit 1\n")
    driver.chmod(0o700)
    git(repo, home, "config", "merge.sentinel.driver", str(driver))
    git(repo, home, "config", "diff.external", str(driver))
    return repo, base, source, flat_target, partial_target, conflict_target


def inventory(repo):
    items = [repo, *repo.rglob("*")]
    return {
        p.relative_to(repo.parent): (
            p.stat().st_mode, p.stat().st_mtime_ns,
            sha256(p.read_bytes()).digest() if p.is_file() else None,
        ) for p in items
    }


def cli(repo, base, source, target, code):
    command = [sys.executable, "-B", str(SCRIPT), "--repo", str(repo), "--base", base,
               "--source", source, "--target", target]
    # A caller's trace, index, object directory or TMPDIR must not redirect writes.
    environ = env(repo.parent)
    marker = repo.parent / "sentinel"
    environ.update(GIT_TRACE=str(marker), GIT_INDEX_FILE=str(repo / ".git/index"),
                   GIT_OBJECT_DIRECTORY=str(repo / ".git/objects"), TMPDIR=str(repo))
    result = subprocess.run(command, cwd=repo.parent, env=environ,
                            capture_output=True, timeout=120)
    assert not marker.exists()
    assert result.returncode == code, ("CLI exit", result.returncode, code)
    assert not result.stderr
    raw = result.stdout + result.stderr
    assert PRIVATE.encode() not in raw
    assert str(repo).encode() not in raw
    assert not re.search(rb"refs/|[0-9a-f]{40}", raw)
    report = json.loads(result.stdout)
    items = report["items"]
    counts = report["summary"]
    assert [i["position"] for i in items] == list(range(1, counts["path_count"] + 1))
    assert counts["three_way_clean"] + counts["three_way_conflict"] == len(items)
    assert all(i["three_way"] in ("clean", "conflict") for i in items)
    assert all(i["reverse_three_way"] in ("clean", "conflict") for i in items)
    assert all(type(value) is int for value in counts.values())
    for item in items:
        assert all(type(value) in (int, bool) for key, value in item.items()
                   if key not in {"three_way", "reverse_three_way", "status"})
    return report


def check_context_and_moves(home):
    repo = home / "sha256"
    repo.mkdir()
    git(repo, home, "init", "-q", "--template=", "--object-format=sha256", "-b", "base")
    old = ":(glob)" + PRIVATE + "*\nold"
    new = PRIVATE + "\tnew"

    def lines(*edits):
        return "".join(f"{'edit' if i in edits else 'line'} {i}\n" for i in range(30))

    base = put(repo, {old: lines()})
    single = put(repo, {old: lines(8)})
    combined = put(repo, {old: lines(8, 10)})
    git(repo, home, "switch", "-q", "--detach", base)
    context = put(repo, {old: lines(6)})
    # Real porcelain oracle: a nearby edit prevents ordinary patch matching,
    # but a merge preserves both. The second target contains the result.
    git(repo, home, "merge", "--squash", single)
    assert (repo / old).read_text() == lines(6, 8)
    integrated = put(repo, {})
    git(repo, home, "switch", "-q", "--detach", base)
    ambiguous = put(repo, {old: lines() + lines(8)})
    git(repo, home, "switch", "-q", "--detach", base)
    moved = put(repo, {old: None, new: lines()})
    moved_conflict = put(repo, {new: lines().replace("line 8", "different")})
    git(repo, home, "switch", "-q", "--detach", moved)
    git(repo, home, "merge", "--squash", single)
    assert (repo / new).read_text() == lines(8) and not (repo / old).exists()

    before = inventory(repo)
    for target, expected in [(context, "applicable"), (integrated, "already_included"),
                             (moved, "applicable"), (moved_conflict, "conflict")]:
        result = cli(repo, base, single, target, int(expected == "conflict"))
        item, = result["items"]
        assert item["status"] == result["status"] == expected
        assert not item["forward"] and not item["reverse"]
        assert not result["summary"]["unmapped_conflicts"]
    rename = cli(repo, base, moved, single, 0)
    assert rename["summary"]["applicable"] == 2
    # The true merge base is 'single'. The requested older base exposes the
    # already-applied first edit, even though both edits share one diff hunk.
    partial = cli(repo, base, combined, single, 0)
    item, = partial["items"]
    assert partial["status"] == "partially_included" and item["patch_units"] == 1
    assert item["changes_target"] and item["reverse_changes_target"]
    duplicate = cli(repo, base, single, ambiguous, 2)
    item, = duplicate["items"]
    assert item["forward"] and item["reverse"] and item["status"] == "uncertain"
    assert inventory(repo) == before


def check_snapshot(home):
    repo = home / "offline"
    repo.mkdir()
    git(repo, home, "init", "-q", "--template=", "-b", "base")
    base = put(repo, {PRIVATE: "before\0binary"})
    source = put(repo, {PRIVATE: "after\0binary"})
    blob = git(repo, home, "rev-parse", source + ":" + PRIVATE)
    remote = home / "local-only"
    shutil.copytree(repo, remote)
    git(repo, home, "config", "remote.origin.url", str(remote))
    git(repo, home, "config", "remote.origin.promisor", "true")
    assert cli(repo, base, source, base, 0)["summary"]["forward_checks"] == 1
    with tempfile.TemporaryDirectory(dir=home) as scratch:
        local, trees = audit.snapshot(Path(scratch), repo, (base, source, base))
        assert not (local.git_dir / "objects/info/alternates").exists()
        assert not local.run("for-each-ref").stdout
        local.run("cat-file", "-e", source, ok=(1,))  # no history copied
        (repo / ".git/objects" / blob[:2] / blob[2:]).rename(home / "withheld")
        local.run("fsck", "--full", "--no-reflogs", *trees)
        before = inventory(repo)
        assert cli(repo, base, source, base, 2)["status"] == "uncertain"
        assert inventory(repo) == before, "missing object fetched or original modified"


def verify(home):
    repo, base, source, flat_target, partial_target, conflict_target = fixture(home)
    before = inventory(repo)
    all_applicable = cli(repo, base, source, base, 0)
    assert all_applicable["status"] == "applicable"
    assert all_applicable["summary"]["path_count"] == 5
    assert all_applicable["summary"]["applicable"] == 5
    assert all(i["forward"] and not i["reverse"] and i["changes_target"]
               for i in all_applicable["items"])

    included = cli(repo, base, source, flat_target, 0)
    assert included["status"] == "already_included"
    assert included["summary"]["already_included"] == 5
    assert all(i["reverse"] and not i["forward"] and not i["changes_target"]
               for i in included["items"])

    partial = cli(repo, base, source, partial_target, 0)
    assert partial["status"] == "partially_included", partial
    assert partial["summary"]["already_included"] == 3, partial
    assert partial["summary"]["partially_included"] == 1, partial
    assert partial["summary"]["applicable"] == 1, partial
    multi, = [i for i in partial["items"] if i["patch_units"] == 2]
    assert not multi["forward"] and not multi["reverse"] and multi["changes_target"]
    assert multi["forward_units"] == multi["reverse_units"] == 1
    assert multi["status"] == "partially_included"

    conflict = cli(repo, base, source, conflict_target, 1)
    assert conflict["status"] == "conflict", conflict
    assert conflict["summary"]["conflict"] == 1, conflict
    assert conflict["summary"]["three_way_conflict"] == 1, conflict

    for bad in (PRIVATE, "HEAD", source[:12], "0" * 40, git(repo, home, "rev-parse", "HEAD^{tree}")):
        invalid = cli(repo, base, source, bad, 2)
        assert invalid["status"] == "uncertain" and invalid["reason"] == "invalid_commit"
    assert cli(repo, base, base, source, 2)["reason"] == "empty_patch"
    assert cli(repo, source, base, base, 2)["reason"] == "base_not_ancestor"
    missing = subprocess.run([sys.executable, "-B", str(SCRIPT), "--target", PRIVATE],
                             cwd=home, env=env(home), capture_output=True, timeout=30)
    assert missing.returncode == 2 and not missing.stdout
    assert missing.stderr == b'{"error":"invalid_arguments"}\n'
    assert inventory(repo) == before, "the source repository changed"

    check_context_and_moves(home)
    check_snapshot(home)

    # Direct Python invocation makes temporary-directory cleanup observable.
    created = []
    def watch(event, args):
        if event == "tempfile.mkdtemp":
            created.append(Path(args[0]))
    sys.addaudithook(watch)
    direct = audit.audit(repo, base, source, partial_target)
    assert direct["status"] == "partially_included"
    assert created and all(not path.exists() for path in created)
    assert inventory(repo) == before, "the source repository changed during direct audit"
    return {
        "ok": True, "fixture_paths": 5, "flattened_patch": "already_included",
        "rename_paths": "checked_without_names", "partial_hunks": "partially_included",
        "real_overlap": "conflict", "source_unchanged": True, "object_formats": 2,
        "same_hunk_overlap": "partially_included", "ambiguous": "uncertain",
        "three_way_context": "applicable", "target_rename_checked": True,
        "temporary_copy_cleaned": True, "offline_snapshot": True,
    }


def main():
    with tempfile.TemporaryDirectory(prefix="rp7p-verify-", dir="/tmp") as temp:
        result = verify(Path(temp))
    print(json.dumps(result, sort_keys=True, separators=(",", ":")))


if __name__ == "__main__":
    main()
