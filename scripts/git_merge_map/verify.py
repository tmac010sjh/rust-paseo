#!/usr/bin/env python3
"""Black-box RP-6F acceptance. All Git writes are inside a fresh temporary HOME."""

import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path


CLI = Path(__file__).resolve().with_name("merge_map.py")
OLD = "old name\tline\n.txt"
NEW = "目录/new name\n.txt"


class Fixture:
    def __init__(self, home):
        self.home = home
        self.repo = home / "repo"
        self.repo.mkdir()
        self.env = dict(HOME=str(home), PATH=os.environ["PATH"], LC_ALL="C", GIT_CONFIG_NOSYSTEM="1",
                        GIT_AUTHOR_NAME="Fixture", GIT_AUTHOR_EMAIL="fixture@example.invalid",
                        GIT_COMMITTER_NAME="Fixture", GIT_COMMITTER_EMAIL="fixture@example.invalid",
                        GIT_AUTHOR_DATE="2025-02-01T00:00:00Z", GIT_COMMITTER_DATE="2025-02-01T00:00:00Z")
        self.git("init", "-q", "-b", "main")
        self.sources = []

    def git(self, *args, data=b""):
        p = subprocess.run(["git", *args], cwd=self.repo, env=self.env, input=data, capture_output=True, timeout=15)
        assert p.returncode == 0, (args, p.stderr)
        return p.stdout.decode().strip()

    def source(self, name, start="base"):
        self.git("switch", "-qc", name, start)
        self.sources.append(name)

    def commit(self, files, title="same title"):
        for name, content in files.items():
            path = self.repo / name
            path.parent.mkdir(exist_ok=True, parents=True)
            path.write_bytes(content if isinstance(content, bytes) else content.encode())
        self.git("add", "-A")
        self.git("commit", "-q", "--allow-empty", "-m", title)
        return self.git("rev-parse", "HEAD")

    def fill_branches(self, base):
        # Real commits and refs, without a checkout for each of the bulk cases.
        stream = []
        while len(self.sources) < 100:
            name = f"topic/{len(self.sources):03}"
            self.sources.append(name)
            stream.append(f"commit refs/heads/{name}\ncommitter Fixture <fixture@example.invalid> 1738368000 +0000\n"
                          f"data 10\nsame title\nfrom {base}\nM 100644 inline {name}\ndata 7\nunique\n\n"
                          f"M 100644 inline shared.txt\ndata {len(name) + 1}\n{name}\n\n\n")
        self.git("fast-import", "--quiet", data="".join(stream).encode())

    def cli(self, *args, code=0, repo=None):
        # Deliberately inherit a bogus repository redirect: only --repo should matter.
        env = dict(self.env, GIT_DIR=str(self.home / "wrong.git"))
        cmd = [sys.executable, "-B", CLI, "--repo", repo or self.repo, *args]
        p = subprocess.run(cmd, cwd=self.home, env=env, capture_output=True, timeout=60)
        assert p.returncode == code, (args[:4], p.returncode, p.stderr, p.stdout[:400])
        if code:
            assert not p.stdout and p.stderr and b"Traceback" not in p.stderr, p.stderr
        else:
            assert not p.stderr, p.stderr
        return p.stdout


def populate(f):
    g = f.git
    ids = {}
    ids["base"] = f.commit({"shared.txt": "start\n", OLD: "old\n", ".gitattributes": "*.txt diff=guard\n"})
    g("branch", "base")
    f.source("ancestor")
    f.commit({"accepted.txt": "included\n"})
    f.source("ancestor-gone")
    f.commit({"gone.txt": "removed\n"})
    f.source("picked")
    ids["picked"] = f.commit({"pick.txt": "ported\n"})
    f.source("mixed", "picked")
    f.commit({"pending.txt": "pending\n"})
    f.source("picked-gone")
    f.commit({"undone.txt": "reverted\n"})
    f.source("twice")
    f.commit({"repeat.txt": "again\n"})
    f.source("squash")
    f.commit({"one.txt": "first\n"})
    f.commit({"two.txt": "second\n"})
    f.source("unique")
    ids["unique"] = f.commit({"shared.txt": "different text\n"})
    f.source("rename")
    (f.repo / NEW).parent.mkdir()
    g("mv", "--", OLD, NEW)
    f.commit({})
    g("switch", "-qc", "unlisted-side", "base")
    f.commit({"side.txt": "side\n"})
    f.source("merge")
    f.commit({"own.txt": "own\n"})
    g("merge", "--no-ff", "-qm", "merge", "unlisted-side")
    f.source("empty")
    f.commit({})
    f.source("binary")
    f.commit({"binary": b"a\0b"})
    f.source("cancelled")
    f.commit({"temporary": "removed\n"})
    g("revert", "--no-edit", "HEAD")
    g("switch", "--orphan", "unrelated", "-q")
    f.commit({"shared.txt": "different text\n"})
    f.sources.append("unrelated")

    # Two independent merges of the same two parents, in opposite orders.
    for name in ("a", "b"):
        g("switch", "-qc", "parent-" + name, "base")
        f.commit({name: name})
    for first, second in (("a", "b"), ("b", "a")):
        g("switch", "-qc", "cross-" + first, "parent-" + first)
        g("merge", "-qm", "cross", "parent-" + second)

    g("switch", "-q", "main")
    f.commit({"shared.txt": "target\n", OLD: "changed\n"})
    g("merge", "--no-ff", "-qm", "accept", "ancestor")
    ids["merge"] = g("rev-parse", "HEAD")
    g("merge", "--no-ff", "-qm", "accept", "ancestor-gone")
    g("revert", "-m", "1", "--no-edit", "HEAD")
    for name in ("picked", "picked-gone", "twice"):
        g("cherry-pick", name)
        ids["target-" + name] = g("rev-parse", "HEAD")
        if name != "picked":
            g("revert", "--no-edit", "HEAD")
    g("cherry-pick", "twice")
    ids["repeated"] = g("rev-parse", "HEAD")
    g("merge", "--squash", "squash")
    ids["squash"] = f.commit({}, "fold two changes")
    ids["binary"] = f.commit({"binary": b"a\0b"})
    ids["empty"] = f.commit({})
    # Cross a patch extraction batch boundary on the shared target side.
    for i in range(22):
        f.commit({"target-only": str(i)})
    ids["main"] = g("rev-parse", "HEAD")
    f.source("equal", "main")
    f.source("ahead", "main")
    f.commit({"ahead.txt": "new\n"})
    f.fill_branches(ids["base"])

    # These refs are not part of the batch. A replacement or a same-name tag must
    # not change the analysis of a short branch name.
    g("switch", "-q", "main")
    g("tag", "picked", "main")
    g("tag", "-am", "pinned", "release", "main")
    g("tag", "file", "main:shared.txt")
    g("replace", ids["unique"], ids["main"])
    g("config", "diff.guard.textconv", "touch textconv-was-run")
    g("config", "diff.external", "touch external-diff-was-run")
    (f.repo / "shared.txt").write_text("staged\n")
    g("add", "shared.txt")
    (f.repo / "shared.txt").write_text("unstaged\n")
    (f.repo / "untracked").write_text("leave me alone\n")
    (f.repo / ".gitattributes").write_text("*.txt -diff\n")
    return ids


def check_batch(f, ids):
    data = f.cli("--target", "main", *f.sources)
    assert data == f.cli("--target", "refs/heads/main", *reversed(f.sources))
    report = json.loads(data)
    assert report["target"] == {"ref": "refs/heads/main", "oid": ids["main"]}
    sources = report["sources"]
    assert len(sources) == 100
    assert [s["ref"] for s in sources] == sorted("refs/heads/" + name for name in f.sources)
    assert all(s["delivery"] == "unknown" for s in sources)
    by = {s["ref"].removeprefix("refs/heads/"): s for s in sources}
    for name in ("ancestor", "ancestor-gone", "equal"):
        assert by[name]["relation"] == "ancestor" and not by[name]["commits"]
    assert not by["ancestor"]["tip_differences"]
    assert by["ancestor-gone"]["tip_differences"] == ["gone.txt"]
    assert "ancestor_tip_changed" in by["ancestor-gone"]["uncertainties"]
    assert by["ahead"]["relation"] == "ahead" and by["ahead"]["counts"] == {"unique": 1}
    assert by["unrelated"]["relation"] == "unknown" and not by["unrelated"]["commits"]
    assert by["unrelated"]["uncertainties"] == ["unrelated_histories"]

    picked = by["picked"]["commits"][0]
    assert picked["oid"] == ids["picked"] != ids["target-picked"]
    assert picked["kind"] == "patch_candidate" and picked["target_matches"] == [ids["target-picked"]]
    assert by["mixed"]["counts"] == {"patch_candidate": 1, "unique": 1}
    assert by["mixed"]["tip_differences"] == ["pending.txt"]
    assert by["twice"]["commits"][0]["target_matches"] == sorted([ids["target-twice"], ids["repeated"]])
    gone = by["picked-gone"]
    assert gone["commits"][0]["target_matches"] == [ids["target-picked-gone"]]
    assert gone["tip_differences"] == ["undone.txt"] and "patch_candidate_tip_changed" in gone["uncertainties"]
    squash = by["squash"]
    assert squash["counts"] == {"unique": 2} and squash["squash_candidates"] == [ids["squash"]]
    assert "possible_squash" in squash["uncertainties"] and not squash["tip_differences"]
    assert "empty_net_change" in by["cancelled"]["uncertainties"]
    assert by["cancelled"]["source_paths"] == ["temporary"]
    assert by["merge"]["counts"] == {"merge": 1, "unique": 2}
    assert by["merge"]["commits"][0]["paths"] == ["own.txt", "side.txt"]
    assert by["merge"]["commits"][0]["kind"] == "merge"
    exceptions = {item["oid"]: item for item in by["unique"]["target_only"]["exceptions"]}
    assert exceptions[ids["merge"]]["kind"] == "merge"
    for reason in ("binary", "empty"):
        assert exceptions[ids[reason]]["reason"] == reason
        assert by[reason]["counts"] == {"uncertain": 1} and by[reason]["commits"][0]["reason"] == reason
    assert "target_exception_overlap" in by["binary"]["uncertainties"]

    assert by["rename"]["source_paths"] == sorted([OLD, NEW])
    assert by["rename"]["overlap_with_target"] == [OLD]
    shared = [name for name in by if name == "unique" or name.startswith("topic/")]
    for name in shared:
        assert by[name]["relation"] == "diverged" and by[name]["counts"] == {"unique": 1}
        assert by[name]["overlap_with_target"] == ["shared.txt"]
    assert report["shared_paths"] == {"pick.txt": ["refs/heads/mixed", "refs/heads/picked"],
                                      "shared.txt": sorted("refs/heads/" + n for n in shared)}


def check_boundaries(f, ids):
    tag = json.loads(f.cli("--target", "refs/tags/release", "refs/heads/picked"))
    assert tag["target"]["oid"] == ids["main"] and tag["sources"][0]["oid"] == ids["picked"]
    cross = json.loads(f.cli("--target", "cross-a", "cross-b"))["sources"][0]
    assert len(cross["merge_bases"]) == 2 and cross["uncertainties"] == ["multiple_merge_bases"]
    assert cross["relation"] == "unknown" and not cross["commits"]
    for bad in ("HEAD", "@", "main~1", "main..picked", "topic/*", "main@{0}", "--all", "missing",
                "refs/remotes/origin/main", "refs/heads/../heads/main", "release", "refs/tags/file"):
        f.cli("--target", "main", "picked", "--", bad, code=2)
    f.cli("--target", "missing", "picked", code=2)
    f.cli("--target", "main", code=2)
    f.cli("--target", "main", "picked", "refs/heads/picked", code=2)
    f.cli("--target", "main", "picked", repo=f.repo / ".git" / "objects", code=2)


def snapshot(repo):
    # Include loose objects/refs, reflogs, index, config, HEAD and dirty files.
    return {p.relative_to(repo): (p.stat().st_mtime_ns, p.read_bytes()) for p in repo.rglob("*") if p.is_file()}


def main():
    with tempfile.TemporaryDirectory(prefix="rp-6f-") as home:
        f = Fixture(Path(home))
        ids = populate(f)
        before = snapshot(f.repo)
        check_batch(f, ids)
        check_boundaries(f, ids)
        assert before == snapshot(f.repo), "analysis changed repository state"
        shallow = f.home / "shallow"
        f.git("clone", "-q", "--no-local", "--depth=1", "--no-checkout", "-b", "main", str(f.repo), str(shallow))
        f.git("-C", str(shallow), "branch", "copy", "main")
        item = json.loads(f.cli("--target", "main", "copy", repo=shallow))["sources"][0]
        assert item["relation"] == "unknown" and item["uncertainties"] == ["shallow_history"]
    print("PASS RP-6F: 100 explicit branches, repeatable JSON, ancestry/patches/merges, revert/squash, "
          "overlaps, uncertain histories, input boundaries and unchanged Git state")


if __name__ == "__main__":
    main()
