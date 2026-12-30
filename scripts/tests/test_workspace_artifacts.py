"""Offline regression for the managed queue's split workspace verification."""
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[2]
QUEUE = Path("/home/ubuntu/ws/project/rust-paseo/scripts/cargo_queue.py")


@unittest.skipUnless(QUEUE.is_file(), "requires the managed host's Cargo queue")
class WorkspaceArtifactTests(unittest.TestCase):
    def test_split_gate_keeps_test_binaries_after_rustdoc(self):
        target = ROOT / "target"
        target.mkdir(exist_ok=True)
        with tempfile.TemporaryDirectory(dir=target, prefix="verify-artifacts-") as tmp:
            project = Path(tmp)
            # Exercise the checkout's verifier against the installed queue.
            script = project / "verify_workspace.py"
            shutil.copyfile(ROOT / "scripts/verify_workspace.py", script)
            (project / "cargo_queue.py").symlink_to(QUEUE)
            (project / "Cargo.toml").write_text(
                '[workspace]\n[package]\nname="artifact-check"\nversion="0.1.0"\nedition="2021"\n'
            )
            (project / "Cargo.lock").write_text(
                'version = 3\n[[package]]\nname = "artifact-check"\nversion = "0.1.0"\n'
            )
            (project / "src").mkdir()
            (project / "src/lib.rs").write_text("""
#[test]
fn keep_artifacts() {
    assert_eq!(env!("RUST_PASEO_POST_BUILD_PRUNE"), "0");
    std::fs::write("test-ran", "ok").unwrap();
}
""")
            env = dict(os.environ, PYTHONPATH=str(QUEUE.parent),
                       CARGO_TARGET_DIR=str(project / "target"),
                       CARGO_NET_OFFLINE="true", RUST_PASEO_SPLIT_TEST="1",
                       RUST_PASEO_POST_BUILD_PRUNE="1")
            result = subprocess.run([sys.executable, "-B", script], cwd=project, env=env,
                                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            self.assertEqual(result.returncode, 0, result.stdout)
            self.assertIn("Doc-tests artifact_check", result.stdout)
            self.assertIn("test keep_artifacts ... ok", result.stdout)
            self.assertEqual((project / "test-ran").read_text(), "ok")
