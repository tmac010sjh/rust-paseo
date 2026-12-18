"""Unit tests for .github/scripts/resolve_release_version.py."""

from __future__ import annotations

import importlib.util
import subprocess
import tempfile
import unittest
from pathlib import Path

SCRIPT_PATH = Path(__file__).resolve().parents[2] / ".github" / "scripts" / "resolve_release_version.py"
spec = importlib.util.spec_from_file_location("resolve_release_version", SCRIPT_PATH)
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)


def _git(cwd: Path, *args: str) -> str:
    res = subprocess.run(["git", "-C", str(cwd), *args], capture_output=True, text=True, check=True)
    return res.stdout.strip()


class ResolveReleaseVersionTests(unittest.TestCase):
    def _init_repo(self, root: Path, version: str = "0.1.0") -> Path:
        _git(root, "init", "-q", "-b", "main")
        _git(root, "config", "user.email", "test@example.com")
        _git(root, "config", "user.name", "Test")
        (root / "Cargo.toml").write_text(
            f'[workspace]\nmembers = []\n\n[workspace.package]\nversion = "{version}"\n',
            encoding="utf-8",
        )
        _git(root, "add", ".")
        _git(root, "commit", "-q", "-m", "initial")
        return root

    def test_starts_at_v0_1_1_and_increments_numerically_past_9(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            repo = self._init_repo(Path(td))
            sha1 = _git(repo, "rev-parse", "HEAD")

            # No existing v0.1.* tag -> v0.1.1
            self.assertEqual(
                mod.resolve_version_tag(repo, ref_type="branch", ref_name="main", sha=sha1),
                ("v0.1.1", "rust-paseo v0.1.1"),
            )

            # Existing tags v0.1.1 .. v0.1.9 on sha1; add a new commit -> v0.1.10 (numeric, not lex)
            _git(repo, "tag", "v0.1.2")
            _git(repo, "tag", "v0.1.9")
            _git(repo, "tag", "main-ac6644637935")
            (repo / "a.txt").write_text("next\n", encoding="utf-8")
            _git(repo, "add", ".")
            _git(repo, "commit", "-q", "-m", "second")
            sha2 = _git(repo, "rev-parse", "HEAD")

            self.assertEqual(
                mod.resolve_version_tag(repo, ref_type="branch", ref_name="main", sha=sha2),
                ("v0.1.10", "rust-paseo v0.1.10"),
            )

            # Idempotent rerun on sha1 reuses highest existing v0.1.* tag on sha1
            self.assertEqual(
                mod.resolve_version_tag(repo, ref_type="branch", ref_name="main", sha=sha1),
                ("v0.1.9", "rust-paseo v0.1.9"),
            )

            # Explicit tag push keeps tag name
            self.assertEqual(
                mod.resolve_version_tag(repo, ref_type="tag", ref_name="v0.2.0", sha=sha2),
                ("v0.2.0", "rust-paseo v0.2.0"),
            )

            # Ancestor commit must not regress Latest
            self.assertFalse(mod.should_mark_latest(repo, ref_type="branch", sha=sha1, latest_sha=sha2))
            self.assertTrue(mod.should_mark_latest(repo, ref_type="branch", sha=sha2, latest_sha=sha1))
            self.assertTrue(mod.should_mark_latest(repo, ref_type="branch", sha=sha2, latest_sha=sha2))


if __name__ == "__main__":
    unittest.main()
