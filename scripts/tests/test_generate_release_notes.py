"""Unit tests for .github/scripts/generate_release_notes.py."""

from __future__ import annotations

import importlib.util
import subprocess
import tempfile
import unittest
from pathlib import Path

SCRIPT_PATH = Path(__file__).resolve().parents[2] / ".github" / "scripts" / "generate_release_notes.py"
spec = importlib.util.spec_from_file_location("generate_release_notes", SCRIPT_PATH)
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)


def _git(cwd: Path, *args: str) -> str:
    res = subprocess.run(["git", "-C", str(cwd), *args], capture_output=True, text=True, check=True)
    return res.stdout.strip()


class GenerateReleaseNotesTests(unittest.TestCase):
    def test_categorizes_commits_expands_changes_body_and_summarizes_modules(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            repo = Path(td)
            _git(repo, "init", "-q", "-b", "main")
            _git(repo, "config", "user.email", "test@example.com")
            _git(repo, "config", "user.name", "Test")

            (repo / "crates" / "paseo-daemon" / "src").mkdir(parents=True)
            (repo / "crates" / "paseo-daemon" / "src" / "lib.rs").write_text("pub fn v() -> u32 { 1 }\n", encoding="utf-8")
            _git(repo, "add", ".")
            _git(repo, "commit", "-q", "-m", "initial")
            _git(repo, "tag", "main-t20261218-080000-111111111111")

            # Commit 1: promoted commit with structured Changes: body
            (repo / "crates" / "paseo-daemon" / "src" / "lib.rs").write_text(
                "pub fn v() -> u32 { 2 }\n// fix\n", encoding="utf-8"
            )
            (repo / "crates" / "paseo-cli" / "tests").mkdir(parents=True)
            (repo / "crates" / "paseo-cli" / "tests" / "smoke.rs").write_text("#[test] fn ok() {}\n", encoding="utf-8")
            _git(repo, "add", ".")
            _git(
                repo,
                "commit",
                "-q",
                "-m",
                (
                    "promote(merge-integration-main): fix(daemon): bound shutdown (+1 more)\n\n"
                    "Changes:\n"
                    "- fix(daemon): bound supervised Pi shutdown wait\n"
                    "- test(cli): cover inspect persistence\n\n"
                    "Verified source: deadbeef\n"
                ),
            )

            # Commit 2: direct perf improvement
            (repo / "crates" / "paseo-daemon" / "src" / "fast.rs").write_text("pub fn fast() {}\n", encoding="utf-8")
            _git(repo, "add", ".")
            _git(repo, "commit", "-q", "-m", "perf(protocol): avoid extra JSON round-trip")
            head_sha = _git(repo, "rev-parse", "HEAD")

            tag = f"main-t20261218-090000-{head_sha[:12]}"
            notes = mod.render_release_notes(
                repo=repo,
                github_repo="tmac010sjh/rust-paseo",
                tag=tag,
                sha=head_sha,
            )

            self.assertIn("changes since `main-t20261218-080000-111111111111`", notes)
            self.assertIn("### Bug Fixes\n- fix(daemon): bound supervised Pi shutdown wait", notes)
            self.assertIn("### Features & Improvements\n- perf(protocol): avoid extra JSON round-trip", notes)
            self.assertIn("### Tests & Verification\n- test(cli): cover inspect persistence", notes)
            self.assertIn("### Changed Modules", notes)
            self.assertIn("`crates/paseo-daemon`", notes)
            self.assertIn("`crates/paseo-cli`", notes)
            self.assertIn(
                f"**Full Changelog**: https://github.com/tmac010sjh/rust-paseo/compare/main-t20261218-080000-111111111111...{tag}",
                notes,
            )


if __name__ == "__main__":
    unittest.main()
