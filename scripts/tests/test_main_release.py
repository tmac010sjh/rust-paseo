from __future__ import annotations

import hashlib
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "release"))
from release import ReleaseError, ReleaseManager, validate_assets  # noqa: E402


class FakeBuilder:
    def __init__(self):
        self.built: list[str] = []
        self.failures: dict[str, int] = {}

    def build(self, sha: str, job: Path) -> list[Path]:
        self.built.append(sha)
        remaining = self.failures.get(sha, 0)
        if remaining:
            self.failures[sha] = remaining - 1
            raise ReleaseError("injected build failure")
        out = job / "out"
        out.mkdir(parents=True, exist_ok=True)
        assets = [out / "rust-paseo-linux-aarch64.tar.gz", out / "rust-paseo-linux-x86_64.tar.gz"]
        for path in assets:
            path.write_bytes(f"{sha} {path.name}".encode())
        (out / "SHA256SUMS").write_text("".join(f"{hashlib.sha256(p.read_bytes()).hexdigest()}  {p.name}\n" for p in assets))
        return [*assets, out / "SHA256SUMS"]


class FakeGitHub:
    def __init__(self):
        self.releases: dict[str, dict] = {}
        self.targets: dict[str, str] = {}
        self.upload_failures = 0
        self.upload_calls = 0
        self.published: list[str] = []
        self.latest = None
        self.private = True
        self.corrupt = False

    def require_private(self):
        if not self.private:
            raise ReleaseError('not private')

    def info(self, tag: str):
        value = self.releases.get(tag)
        return json.loads(json.dumps(value)) if value else None

    def create_draft(self, tag: str, sha: str):
        if tag in self.releases:
            raise AssertionError('duplicate release creation')
        self.releases[tag] = {"tagName": tag, "targetCommitish": sha, "isDraft": True, "isPrerelease": False,
                              "url": f"https://example.invalid/{tag}", "assets": []}

    def upload(self, tag: str, assets: list[Path]):
        self.upload_calls += 1
        if self.upload_failures:
            self.upload_failures -= 1
            raise ReleaseError("injected upload interruption")
        self.releases[tag]['assets'] = [
            {'name': p.name, 'state': 'uploaded', 'size': p.stat().st_size,
             'digest': 'sha256:' + hashlib.sha256(p.read_bytes()).hexdigest()} for p in assets
        ]
        if self.corrupt:
            self.releases[tag]['assets'][0]['digest'] = 'sha256:' + '0' * 64

    def publish(self, tag: str, latest: bool):
        self.releases[tag]["isDraft"] = False
        self.targets[tag] = self.releases[tag]['targetCommitish']
        if latest:
            self.latest = tag
        self.published.append(tag)

    def tag_commit(self, tag: str):
        return self.targets.get(tag)


class MainReleaseTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="main-release-test-")
        self.root = Path(self.temp.name)
        self.origin, self.work, self.mirror = self.root / "origin.git", self.root / "work", self.root / "mirror.git"
        self.git("init", "--bare", "--initial-branch=main", str(self.origin), cwd=self.root)
        self.git("init", "--initial-branch=main", str(self.work), cwd=self.root)
        self.git("config", "user.name", "Release Test", cwd=self.work)
        self.git("config", "user.email", "release-test@example.invalid", cwd=self.work)
        self.git("remote", "add", "origin", str(self.origin), cwd=self.work)
        self.commit("baseline", "baseline.txt", "baseline")
        self.git("push", "-u", "origin", "main", cwd=self.work)
        self.git("clone", "--bare", str(self.origin), str(self.mirror), cwd=self.root)
        self.config = {
            "mirror": str(self.mirror), "remote": str(self.origin), "git_home": str(self.root),
            "gh": "/bin/false", "gh_config_dir": str(self.root), "github_repo": "example/private",
            "state": str(self.root / "state.json"), "lock": str(self.root / "lock"),
            "jobs_dir": str(self.root / "jobs"), "build_user": "root",
            "target_dir": str(self.root / "target"), "toolchain_dir": "/usr",
        }
        self.config_path = self.root / "config.json"
        self.config_path.write_text(json.dumps(self.config))
        self.builder, self.github = FakeBuilder(), FakeGitHub()
        self.manager = self.manager_for()
        self.baseline = self.git("rev-parse", "HEAD", cwd=self.work).strip()
        self.manager.initialize(self.baseline)

    def tearDown(self):
        self.temp.cleanup()

    def git(self, *args: str, cwd: Path):
        return subprocess.run(["git", *args], cwd=cwd, check=True, text=True, capture_output=True).stdout

    def commit(self, message: str, filename: str, content: str) -> str:
        (self.work / filename).write_text(content)
        self.git("add", filename, cwd=self.work)
        self.git("commit", "-m", message, cwd=self.work)
        return self.git("rev-parse", "HEAD", cwd=self.work).strip()

    def push_main(self):
        self.git("push", "origin", "main", cwd=self.work)

    def manager_for(self):
        manager = ReleaseManager(self.config_path)
        manager.builder = self.builder
        manager.github = self.github
        manager.git.tag_commit = self.github.tag_commit
        return manager

    def release_shas(self):
        return [tag.removeprefix("main-") for tag in self.github.published]

    def test_baseline_is_not_backfilled(self):
        old = self.commit("old history", "old.txt", "old")
        self.push_main()
        # A fresh activation baseline deliberately starts at the current remote head.
        fresh = self.root / "fresh.json"
        config = dict(self.config, state=str(self.root / "fresh-state.json"), lock=str(self.root / "fresh.lock"))
        fresh.write_text(json.dumps(config))
        manager = ReleaseManager(fresh)
        manager.builder, manager.github = self.builder, self.github
        manager.git.tag_commit = self.github.tag_commit
        manager.initialize(old)
        new = self.commit("enabled commit", "new.txt", "new")
        self.push_main()
        manager.poll()
        self.assertEqual(self.release_shas(), [new])
        self.assertNotIn(old, self.release_shas())

    def test_batch_first_parent_merge_and_duplicate_poll(self):
        first = self.commit("first", "first.txt", "1")
        self.git("branch", "side", cwd=self.work)
        second = self.commit("second", "second.txt", "2")
        self.git("checkout", "side", cwd=self.work)
        side = self.commit("side", "side.txt", "s")
        self.git("checkout", "main", cwd=self.work)
        self.git("merge", "--no-ff", "side", "-m", "merge side", cwd=self.work)
        merge = self.git("rev-parse", "HEAD", cwd=self.work).strip()
        self.push_main()
        self.manager.poll()
        self.assertEqual(self.release_shas(), [first, second, merge])
        self.assertNotIn(side, self.release_shas())
        self.assertEqual(len(self.release_shas()), 3)
        count = len(self.builder.built)
        self.manager.poll()
        self.assertEqual(len(self.builder.built), count)
        self.assertEqual(self.release_shas().count(merge), 1)

    def test_failure_quarantine_allows_newer_fix_and_manual_retry(self):
        broken = self.commit("broken", "broken.txt", "broken")
        fix = self.commit("fix", "fix.txt", "fixed")
        self.push_main()
        self.builder.failures[broken] = 5
        for attempt in range(5):
            self.manager.poll()
            state = json.loads(Path(self.config["state"]).read_text())
            if attempt < 4:
                self.assertFalse(state['failures'][broken]['quarantined'])
                self.assertNotIn(fix, self.builder.built)
            if broken in state["failures"]:
                state["failures"][broken]["retry_after"] = 0
                Path(self.config["state"]).write_text(json.dumps(state))
        state = json.loads(Path(self.config["state"]).read_text())
        self.assertTrue(state["failures"][broken]["quarantined"])
        self.assertIn(fix, state["released"])
        self.manager.retry(broken)
        self.assertEqual(self.github.latest, f'main-{fix}')
        self.assertIn(broken, json.loads(Path(self.config["state"]).read_text())["released"])

    def test_upload_interruption_leaves_draft_and_retry_completes(self):
        sha = self.commit("publish me", "one.txt", "one")
        self.push_main()
        self.github.upload_failures = 1
        self.manager.poll()
        tag = f"main-{sha}"
        self.assertTrue(self.github.releases[tag]["isDraft"])
        self.assertNotIn(sha, json.loads(Path(self.config["state"]).read_text())["released"])
        state = json.loads(Path(self.config["state"]).read_text())
        state["failures"][sha]["retry_after"] = 0
        Path(self.config["state"]).write_text(json.dumps(state))
        self.manager.poll()
        self.assertFalse(self.github.releases[tag]["isDraft"])
        self.assertEqual(len(self.github.releases[tag]["assets"]), 3)

    def test_private_check_pause_and_lock(self):
        sha = self.commit('one', 'file', 'a')
        self.push_main()
        with self.manager._locked(), self.assertRaises(ReleaseError):
            self.manager_for().poll()
        self.manager.set_paused(True)
        self.manager_for().poll()
        self.manager.set_paused(False)
        self.github.private = False
        with self.assertRaises(ReleaseError):
            self.manager.poll()
        self.assertEqual(self.builder.built, [])
        self.github.private = True
        self.manager.poll()
        self.assertEqual(self.release_shas(), [sha])

    def test_wrong_tag_prevents_upload(self):
        sha = self.commit('wrong tag', 'file', 'a')
        self.push_main()
        self.github.targets[f'main-{sha}'] = self.baseline
        self.manager.poll()
        self.assertEqual(self.github.upload_calls, 0)
        self.assertFalse(self.github.published)

    def test_mismatched_uploaded_digest_keeps_draft(self):
        sha = self.commit('one', 'file', 'a')
        self.push_main()
        self.github.corrupt = True
        self.manager.poll()
        self.assertTrue(self.github.releases[f'main-{sha}']['isDraft'])
        self.assertFalse(self.github.published)
        self.manager.poll()
        self.assertEqual(self.github.upload_calls, 1)
        self.github.corrupt = False
        self.manager.retry(sha)
        self.manager.poll()
        self.assertEqual(self.release_shas(), [sha])

    def test_recovery_after_publish_before_cursor_save(self):
        sha = self.commit('publish', 'file', 'a')
        self.push_main()
        self.manager.git.fetch()
        self.manager._publish_commit(sha, True)
        self.manager_for().poll()
        self.assertEqual(self.release_shas(), [sha])
        self.assertEqual(self.builder.built, [sha])
        self.assertEqual(self.manager._load()['cursor'], sha)
        self.assertFalse(any(Path(self.config['jobs_dir']).iterdir()))

    def test_no_retry_of_old_history_or_reset(self):
        with self.assertRaises(ReleaseError):
            self.manager.retry(self.baseline)
        with self.assertRaises(ReleaseError):
            self.manager.initialize()
        self.assertFalse(self.github.published)

    def test_rewrite_of_failed_unreleased_tip(self):
        failed = self.commit('failed', 'file', 'one')
        self.builder.failures[failed] = 1
        self.push_main()
        self.manager.poll()
        self.git('checkout', '-b', 'replacement', self.baseline, cwd=self.work)
        self.commit('replacement', 'file', 'two')
        self.git('push', '--force', 'origin', 'replacement:main', cwd=self.work)
        with self.assertRaises(ReleaseError):
            self.manager.poll()
        self.assertEqual(self.builder.built, [failed])

    def test_manifest_must_cover_exactly_two_relative_regular_files(self):
        job = self.root / 'artifacts'
        a, b, manifest = self.builder.build(self.baseline, job)
        self.assertEqual(set(validate_assets(a.parent)), {a, b, manifest})
        original = manifest.read_text()
        for invalid in [original.replace(a.name, str(a)), original.splitlines(True)[0] * 2,
                        original.replace(a.name, '../unknown'), original[1:]]:
            manifest.write_text(invalid)
            with self.assertRaises(ReleaseError):
                validate_assets(a.parent)
        manifest.write_text(original)
        a.rename(job / 'other')
        a.symlink_to(job / 'other')
        with self.assertRaises(ReleaseError):
            validate_assets(a.parent)

    def test_restart_reads_persisted_cursor_without_republishing(self):
        sha = self.commit("restart", "restart.txt", "ok")
        self.push_main()
        self.manager.poll()
        restarted = self.manager_for()
        restarted.poll()
        self.assertEqual(self.release_shas(), [sha])
        self.assertEqual(self.builder.built.count(sha), 1)

    def test_second_parent_ancestry_does_not_preserve_first_parent_cursor(self):
        cursor = self.commit("release cursor", "cursor.txt", "one")
        self.push_main()
        self.manager.poll()
        self.git("checkout", "-b", "alternate", self.baseline, cwd=self.work)
        self.commit("new primary line", "alternate.txt", "other")
        self.git("merge", "--no-ff", cursor, "-m", "cursor as side parent", cwd=self.work)
        self.git("push", "--force", "origin", "alternate:main", cwd=self.work)
        with self.assertRaises(ReleaseError):
            self.manager.poll()
        state = json.loads(Path(self.config["state"]).read_text())
        self.assertEqual(state["cursor"], cursor)

    def test_non_descendant_rewrite_stops_without_state_reset(self):
        sha = self.commit("cursor", "cursor.txt", "one")
        self.push_main()
        self.manager.poll()
        cursor = json.loads(Path(self.config["state"]).read_text())["cursor"]
        self.git("checkout", "--orphan", "rewrite", cwd=self.work)
        self.git("rm", "-rf", ".", cwd=self.work)
        rewritten = self.commit("rewritten root", "fresh.txt", "new root")
        self.git("push", "--force", "origin", "rewrite:main", cwd=self.work)
        with self.assertRaises(ReleaseError):
            self.manager.poll()
        self.assertEqual(json.loads(Path(self.config["state"]).read_text())["cursor"], cursor)
        self.assertNotEqual(sha, rewritten)


if __name__ == "__main__":
    unittest.main()
