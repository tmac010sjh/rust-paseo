#!/usr/bin/env python3
"""Black-box acceptance with synthetic ledgers and real disposable Git repositories."""

from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile


CLI = Path(__file__).resolve().with_name("delta.py")
SECRET = "fixture-content-must-not-be-reported"
OLD = "old name\tline\n.txt"
NEW = "private-neighbor/新 name\n.txt"
PUBLIC = sorted(["alpha.txt", "local.json.note", OLD, NEW])
PRIVATE = ["local.json", "private/local.txt"]


def inventory(repo):
    # Include the object DB, refs, logs, index, dirty/untracked files and directories.
    return {p.relative_to(repo): (p.stat().st_mode, p.stat().st_mtime_ns,
                                  sha256(p.read_bytes()).digest() if p.is_file() else None)
            for p in [repo, *repo.rglob("*")]}


class Fixture:
    def __init__(self, home, fmt="sha1"):
        self.home, self.repo = home, home / "repo"
        self.repo.mkdir()
        self.env = dict(HOME=str(home), TMPDIR=str(home), PATH=os.environ["PATH"], LC_ALL="C",
                        GIT_ALLOW_PROTOCOL="", GIT_TERMINAL_PROMPT="0", GIT_CONFIG_NOSYSTEM="1",
                        GIT_CONFIG_GLOBAL=os.devnull, GIT_ATTR_NOSYSTEM="1",
                        GIT_AUTHOR_NAME="Fixture", GIT_AUTHOR_EMAIL="fixture@example.invalid",
                        GIT_COMMITTER_NAME="Fixture", GIT_COMMITTER_EMAIL="fixture@example.invalid")
        self.git("init", "-q", "--template=", "--object-format=" + fmt, "-b", "main")

    def git(self, *args, data=b"", code=0):
        p = subprocess.run(["git", *args], input=data, capture_output=True, cwd=self.repo,
                           env=self.env, timeout=20)
        assert p.returncode == code, (args[0], p.returncode, code)
        return p.stdout

    def oid(self, ref="HEAD"):
        return self.git("rev-parse", ref).decode().strip()

    def put(self, files):
        for path, text in files.items():
            file = self.repo / path
            if text is None:
                file.unlink()
            else:
                file.parent.mkdir(parents=True, exist_ok=True)
                file.write_text(text, encoding="utf-8")

    def commit(self, files, label):
        self.put(files)
        self.git("add", "-A")
        self.git("commit", "-qm", SECRET + " " + label)
        return self.oid()

    def cli(self, ledger, code=0, repeat=False):
        path = self.home / "synthetic.json"
        path.write_text(ledger if isinstance(ledger, str) else json.dumps(ledger))
        marker = self.home / "sentinel"
        # The CLI must not inherit caller Git redirections even for merge trials.
        env = dict(self.env, GIT_DIR=str(marker), GIT_INDEX_FILE=str(self.repo / ".git/index"),
                   GIT_OBJECT_DIRECTORY=str(self.repo / ".git/objects"), GIT_TRACE=str(marker),
                   TMPDIR=str(self.repo))
        command = [sys.executable, str(CLI), "--repo", str(self.repo), "--ledger", str(path)]
        before = inventory(self.repo)
        previous = None
        for _ in range(2 if repeat else 1):
            p = subprocess.run(command, env=env, capture_output=True, cwd=self.home, timeout=60)
            assert p.returncode == code and not p.stderr, ("CLI", p.returncode, code)
            assert SECRET.encode() not in p.stdout and bytes(self.home) not in p.stdout
            assert not marker.exists() and inventory(self.repo) == before, "source repository changed"
            assert previous is None or p.stdout == previous, "non-deterministic report"
            previous = p.stdout
        return json.loads(previous)


def row(base, failed, source="topic", name="trial"):
    return {"id": name, "source_ref": source, "base_sha": base, "failed_sha": failed}


def ledger(*rows, integration="integration", main="main", exclude=("private/", "local.json")):
    return {"integration_ref": integration, "main_ref": main, "exclude_paths": list(exclude),
            "failures": list(rows)}


def paths_with(comparison, status):
    return sorted(item["path"] for item in comparison["items"] if item["status"] == status)


def filtered_and_reverted(f):
    base = f.commit({"alpha.txt": "old\n", OLD: "to move\n", "private/local.txt": "0\n",
                     "local.json": "0\n", ".gitattributes": "*.txt merge=probe\n"}, "base")
    f.git("branch", "integration")
    f.git("switch", "-qc", "topic")
    first = f.commit({"alpha.txt": SECRET + "\n", **dict.fromkeys(PRIVATE, "private source\n")}, "first")
    failed = f.commit({OLD: None, NEW: "to move\n", "local.json.note": "visible\n"}, "second")
    f.git("tag", "-a", "failed", "-m", SECRET)
    current = f.commit({"next.txt": "later\n", "private/local.txt": "advanced\n"}, "third")
    f.git("switch", "-q", "integration")
    f.git("merge", "--no-ff", "-qm", "integrate", failed)
    integration = f.commit({"unrelated": "other\n"}, "unrelated integration change")
    f.git("switch", "-q", "main")
    f.commit({**dict.fromkeys(PRIVATE, "private main\n"), "only-main": "other\n"}, "pre-promotion")
    diff = ("diff", "--binary", "--no-renames", base, failed, "--", ".")
    f.git("apply", "--check", "--index", data=f.git(*diff), code=1)
    # Actually promote just the public delta, independent of the review tool.
    patch = f.git(*diff, ":(exclude)private/", ":(exclude)local.json")
    f.git("apply", "--index", data=patch)
    promoted = f.commit({}, "filtered promotion")
    f.put({"alpha.txt": "staged\n"})
    f.git("add", "alpha.txt")
    f.put({"alpha.txt": "dirty\n", "untracked": SECRET})
    hook = f.repo / ".git/probe"
    hook.write_text(f"#!/bin/sh\ntouch '{f.home / 'sentinel'}'\nexit 1\n")
    hook.chmod(0o700)
    f.git("config", "merge.probe.driver", str(hook))
    f.git("config", "diff.external", str(hook))
    data = ledger(row(base, failed))
    out = f.cli(data, repeat=True)
    assert out["integration"] == {"ref": "refs/heads/integration", "sha": integration}
    assert out["main"] == {"ref": "refs/heads/main", "sha": promoted}
    trial, = out["failures"]
    old, now = trial["failed"], trial["current"]
    assert trial["base_sha"] == base and old["sha"] == failed and now["sha"] == current
    assert trial["source_delta"] == {"status": "source_advanced", "public_differences": ["next.txt"],
                                     "excluded_differences": ["private/local.txt"]}
    assert trial["integration_main_delta"] == {"public_differences": [], "excluded_differences": PRIVATE}
    assert old["public_paths"] == PUBLIC and old["excluded_paths"] == PRIVATE
    assert old["integration"]["status"] == "directly_included"
    assert old["main"]["status"] == "public_equivalent"
    assert old["main"]["history"]["relation"] == "diverged"
    assert old["main"]["tip_differences"] == [] and old["main"]["excluded_differences"] == PRIVATE
    for side in ("integration", "main"):
        assert paths_with(old[side], "already_included") == PUBLIC
        assert now[side]["status"] == "partially_included"
        assert paths_with(now[side], "applicable") == now[side]["tip_differences"] == ["next.txt"]
    raw = f.cli(ledger(row(base, failed, "refs/tags/failed"), exclude=[]))["failures"][0]
    assert raw["source_delta"]["status"] == "unchanged"
    assert raw["failed"]["main"]["status"] == "still_conflicting"
    assert paths_with(raw["failed"]["main"], "conflict") == PRIVATE

    f.git("config", "--unset", "diff.external")
    f.git("config", "--unset", "merge.probe.driver")
    f.git("restore", "--staged", "--worktree", "alpha.txt")
    f.git("revert", "--no-edit", promoted)
    f.git("switch", "-q", "integration")
    # Revert only the *earlier* source commit. Checking failed^..failed would miss it.
    f.git("revert", "--no-edit", first)
    trial = f.cli(data)["failures"][0]
    old = trial["failed"]
    assert old["integration"]["history"]["relation"] == "ancestor"
    assert old["integration"]["status"] == "partially_included"
    assert paths_with(old["integration"], "applicable") == old["integration"]["tip_differences"] == ["alpha.txt"]
    assert old["main"]["status"] == "applicable" and old["main"]["tip_differences"] == PUBLIC
    assert all(p["same_as_base"] and p["changes_target"] for p in old["main"]["items"])
    assert trial["integration_main_delta"]["public_differences"] == sorted(set(PUBLIC) - {"alpha.txt"})


def hunks_and_history(f):
    path = "hunks.txt"
    lines = [f"line {n}\n" for n in range(80)]
    base = f.commit({path: "".join(lines)}, "base")
    f.git("switch", "-qc", "topic")
    lines[5] = "first edit\n"
    partial = "".join(lines)
    lines[40] = "second edit\n"
    failed = f.commit({path: "".join(lines)}, "original")
    f.git("switch", "-qc", "integration", base)
    f.git("cherry-pick", "--no-commit", failed)
    copied = f.commit({}, "same patch, different commit")
    f.git("revert", "--no-edit", copied)
    f.git("switch", "-q", "main")
    f.commit({path: partial}, "first hunk only")
    data = ledger(row(base, failed))
    old = f.cli(data)["failures"][0]["failed"]
    assert old["integration"]["history"]["patch_candidates"] == {failed: [copied]}
    assert old["integration"]["status"] == "applicable" and old["integration"]["tip_differences"] == [path]
    item, = old["main"]["items"]
    assert old["main"]["status"] == item["status"] == "partially_included"
    assert item["forward_units"] == item["reverse_units"] == 1 and item["patch_units"] == 2
    lines[72] = "independent main change\n"
    f.commit({path: "".join(lines)}, "both and more")
    f.git("switch", "-q", "integration")
    lines[5] = "conflicting edit\n"
    f.commit({path: "".join(lines)}, "conflict")
    f.git("merge", "--no-commit", "topic", code=1)
    assert f.git("diff", "--name-only", "--diff-filter=U", "-z") == path.encode() + b"\0"
    old = f.cli(data)["failures"][0]["failed"]
    assert old["integration"]["status"] == "still_conflicting"
    assert paths_with(old["integration"], "conflict") == [path]
    assert old["main"]["tip_differences"] == [path] and old["main"]["status"] == "public_equivalent"
    assert not old["main"]["items"][0]["changes_target"]


def renamed_and_incomplete(f):
    original = "before.txt"
    moved = "renamed/after.txt"
    lines = [f"line {n}\n" for n in range(30)]
    base = f.commit({original: "".join(lines)}, "base")
    f.git("switch", "-qc", "topic")
    lines[10] = "source\n"
    failed = f.commit({original: "".join(lines)}, "topic")
    f.git("branch", "integration")
    f.git("switch", "-q", "main")
    lines[10] = "target\n"
    f.commit({original: None, moved: "".join(lines)}, "target moved and edited")
    f.git("merge", "--no-commit", "topic", code=1)
    assert f.git("diff", "--name-only", "--diff-filter=U", "-z") == moved.encode() + b"\0"
    old = f.cli(ledger(row(base, failed)))["failures"][0]["failed"]
    item, = old["main"]["items"]
    assert old["main"]["status"] == "still_conflicting"
    assert item["path"] == original and item["target_path"] == moved

    # A commit can exist locally even though its tree is unavailable. Never
    # interpret a failed diff as an empty one, or discard independent evidence.
    identity = "Fixture <fixture@example.invalid> 1700000000 +0000"
    raw = (f"tree {'0' * len(base)}\nparent {base}\nauthor {identity}\n"
           f"committer {identity}\n\n{SECRET}\n").encode()
    broken = f.git("hash-object", "-w", "-t", "commit", "--stdin", data=raw).decode().strip()
    f.git("branch", "no-tree", broken)
    out = f.cli(ledger(row(base, broken), row(base, failed, "no-tree", "other")))
    for trial, bad, good in zip(out["failures"], ("failed", "current"), ("current", "failed")):
        assert trial["source_delta"]["status"] == "insufficient_evidence"
        assert trial[bad]["main"]["status"] == "insufficient_evidence"
        assert trial[good]["integration"]["status"] == "directly_included"
    trial, = f.cli(ledger(row(base, failed), main="no-tree"))["failures"]
    assert trial["integration_main_delta"]["status"] == "insufficient_evidence"
    assert trial["failed"]["main"]["status"] == "insufficient_evidence"
    assert trial["failed"]["integration"]["status"] == "directly_included"


def boundaries(f):
    base = f.commit({"public": "start\n"}, "base")
    f.git("switch", "-qc", "topic")
    private = f.commit({"private/a": "hidden\n"}, "private only")
    failed = f.commit({"public": "new\n"}, "new")
    f.git("branch", "integration")
    f.git("switch", "-q", "main")
    f.commit({"independent": "other\n"}, "other")
    rows = [row(base, private, name="excluded"), row(base, failed, "missing", "no-ref"),
            row(base, failed[:10], name="short"), row(base, "0" * len(base), name="absent"),
            row(base, f.oid("topic^{tree}"), name="tree"), row(failed, private, name="wrong-base"),
            row(base, failed, "main", "rewritten"), row(base, failed, "refs/heads/topic", "pinned"),
            row(base, failed, "earlier", "rewound"), row(base, base, name="empty")]
    f.git("branch", "earlier", private)
    report = f.cli(ledger(*rows))
    by_id = {r["id"]: r for r in report["failures"]}
    assert len(by_id) == len(rows)
    assert by_id["excluded"]["failed"]["main"]["reason"] == "empty_public_patch"
    assert by_id["empty"]["failed"]["integration"]["reason"] == "empty_public_patch"
    assert by_id["no-ref"]["current"]["main"]["status"] == "insufficient_evidence"
    assert by_id["no-ref"]["failed"]["integration"]["status"] == "directly_included"
    for key in ("short", "absent", "tree"):
        assert by_id[key]["failed"]["main"]["status"] == "insufficient_evidence"
        assert by_id[key]["current"]["integration"]["status"] == "directly_included"
    assert by_id["wrong-base"]["failed"]["main"]["reason"] == "base_not_source_ancestor"
    assert by_id["wrong-base"]["current"]["main"]["reason"] == "base_not_target_ancestor"
    assert by_id["rewritten"]["source_delta"]["status"] == "source_rewritten"
    assert by_id["rewound"]["source_delta"]["status"] == "source_rewound"
    assert by_id["pinned"]["source_delta"]["status"] == "unchanged"
    data = ledger(row(base, failed), main="missing")
    old = f.cli(data)["failures"][0]["failed"]
    assert old["main"]["reason"] == "missing_target_ref" and old["integration"]["status"] == "directly_included"
    for invalid in ("HEAD", "refs/remotes/origin/main", "topic~1", "--all", "topic*", "@"):
        f.cli(ledger(row(base, failed, invalid)), code=2)
    for invalid in ("/absolute", "../escape", "private//", "."):
        f.cli(ledger(row(base, failed), exclude=[invalid]), code=2)
    f.cli(ledger(rows[0], rows[0]), code=2)
    f.cli(ledger(rows[0], main=[]), code=2)
    f.cli('{"failures":[],"failures":null}', code=2)
    (f.repo / ".git/shallow").write_text(base + "\n")
    trial = f.cli(ledger(row(base, failed)))["failures"][0]
    assert trial["source_delta"]["status"] == "insufficient_evidence"
    assert trial["failed"]["integration"]["reason"] == trial["current"]["main"]["reason"] == "shallow_history"


def main():
    for check, fmt in ((filtered_and_reverted, "sha1"), (hunks_and_history, "sha256"),
                       (renamed_and_incomplete, "sha1"), (boundaries, "sha1")):
        with tempfile.TemporaryDirectory(prefix="promote-delta-check-", dir="/tmp") as home:
            check(Fixture(Path(home), fmt))
        print(f"PASS {check.__name__} ({fmt}, real Git, read-only CLI)")


if __name__ == "__main__":
    main()
