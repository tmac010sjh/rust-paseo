from __future__ import annotations

import hashlib
import importlib.util
import io
import json
import os
import struct
import subprocess
import sys
import tarfile
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch


def _preview_script(root: Path) -> Path:
    # This host-only helper is gitignored and absent from linked worktrees.
    relative = Path("scripts/release/auto_deploy_preview.py")
    local = root / relative
    if local.is_file() or not (root / ".git").is_file():
        return local
    common = Path(subprocess.check_output(
        ["git", "rev-parse", "--path-format=absolute", "--git-common-dir"],
        cwd=root, text=True,
    ).rstrip("\n"))
    return common.parent / relative if common.name == ".git" else local


SCRIPT = _preview_script(Path(__file__).resolve().parents[2])
SPEC = importlib.util.spec_from_file_location("auto_deploy_preview", SCRIPT)
adp = importlib.util.module_from_spec(SPEC)
with patch.object(sys, "dont_write_bytecode", True):
    SPEC.loader.exec_module(adp)


def _make_fake_elf_bytes(machine: int = 183) -> bytes:
    # Minimal 64-bit LE ELF header (20+ bytes)
    hdr = bytearray(64)
    hdr[0:4] = b"\x7fELF"
    hdr[4] = 2  # 64-bit
    hdr[5] = 1  # little-endian
    struct.pack_into("<H", hdr, 18, machine)
    return bytes(hdr)


def _make_release_bundle(stage_dir: Path, *, asset_name: str, commit_sha: str, payload: bytes) -> None:
    archive = stage_dir / asset_name
    with tarfile.open(archive, "w:gz") as tf:
        binfo = tarfile.TarInfo(name="rust-paseo")
        binfo.size = len(payload)
        binfo.mode = 0o755
        tf.addfile(binfo, io.BytesIO(payload))
        txt = f"Source commit: {commit_sha}\nTarget: aarch64-unknown-linux-gnu\n".encode()
        tinfo = tarfile.TarInfo(name="BUILD.txt")
        tinfo.size = len(txt)
        tinfo.mode = 0o644
        tf.addfile(tinfo, io.BytesIO(txt))
    digest = hashlib.sha256(archive.read_bytes()).hexdigest()
    (stage_dir / "SHA256SUMS").write_text(f"{digest}  {asset_name}\n", encoding="utf-8")


class AutoDeployPreviewTests(unittest.TestCase):
    def _make_env(self, td: str):
        root = Path(td)
        opt_root = root / "opt"
        old_dir = opt_root / "6051562"
        old_dir.mkdir(parents=True)
        (old_dir / "rust-paseo").write_bytes(_make_fake_elf_bytes(183))
        os.chmod(old_dir / "rust-paseo", 0o755)
        os.symlink(str(old_dir), str(opt_root / "current"))

        preview_home = root / ".paseo-rust-preview"
        preview_home.mkdir()
        (preview_home / "config.json").write_text("{\"keep\": true}\n")
        (preview_home / "daemon-keypair.json").write_text("{}\n")
        (preview_home / "server-id").write_text("srv_test\n")
        (preview_home / "provider-home").mkdir()
        (preview_home / "provider-home" / "auth.json").write_text("{}\n")
        (preview_home / "terminal-home").mkdir()
        (preview_home / "agents").mkdir()
        (preview_home / "agents" / "old.json").write_text("{}\n")
        (preview_home / "timelines").mkdir()
        (preview_home / "daemon-processes").mkdir()
        (preview_home / "daemon-processes" / "proc1").write_text("123\n")

        status_json = root / "status.json"
        status_json.write_text(json.dumps({
            "counts": {"running": 2, "pending": 1},
            "subprojects": [{"id": "bug-1", "paseo_agent_id": "stale-agent-1", "paseo_status": "running", "paseo_session_rounds": 3}],
        }))

        spool_dir = root / "spool"
        state_file = root / "state.json"
        lock_file = root / "deploy.lock"
        deployer = adp.PreviewAutoDeployer(
            repo_dir=root,
            opt_root=opt_root,
            preview_home=preview_home,
            state_file=state_file,
            lock_file=lock_file,
            spool_dir=spool_dir,
            status_json=status_json,
            control_pw_file=root / "unused-control-password",
            control_port=0,
            min_interval_sec=0,
            arch="aarch64",
        )
        # Fail closed if an unexpected branch tries to reach host services.
        self.enterContext(patch.object(deployer, "_run", side_effect=AssertionError("host command")))
        return root, opt_root, old_dir, preview_home, status_json, spool_dir, deployer

    def test_clear_preview_refuses_node_paseo_and_preserves_identity(self):
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            node_home = root / ".paseo"
            node_home.mkdir()
            with self.assertRaises(adp.DeployError):
                adp.clear_preview_runtime_state(node_home)

            _, _, _, preview_home, _, _, _ = self._make_env(td)
            removed = adp.clear_preview_runtime_state(preview_home)
            self.assertIn("agents", removed)
            self.assertIn("timelines", removed)
            self.assertFalse((preview_home / "agents").exists())
            self.assertTrue((preview_home / "config.json").is_file())
            self.assertTrue((preview_home / "daemon-keypair.json").is_file())
            self.assertTrue((preview_home / "provider-home" / "auth.json").is_file())
            self.assertTrue((preview_home / "terminal-home").is_dir())
            self.assertEqual(list((preview_home / "daemon-processes").iterdir()), [])

    def test_failed_health_gate_auto_rolls_back_quarantines_and_spools_bug(self):
        with tempfile.TemporaryDirectory() as td:
            _, opt_root, old_dir, preview_home, status_json, spool_dir, deployer = self._make_env(td)
            new_sha = "deadbeef1234567890abcdef1234567890abcdef"
            resumed = []

            def fake_download(tag, stage_dir):
                _make_release_bundle(
                    stage_dir,
                    asset_name=deployer.asset_name,
                    commit_sha=new_sha,
                    payload=_make_fake_elf_bytes(183),
                )
                return stage_dir / "extracted_bin" if False else (
                    self._extract_bundle(stage_dir, deployer.asset_name),
                    new_sha,
                )

            def fake_health_gate(expected_dir, wait_sec=20):
                # Fail new version, succeed on rollback to old_dir
                if expected_dir.resolve() != old_dir.resolve():
                    raise adp.DeployError("Gate 5 failed (session creation): DAEMON_REQUEST_TIMEOUT")
                return {"daemon_pid": 1234, "daemon_node": str(old_dir / "rust-paseo")}

            with (
                patch.object(deployer, "fetch_release_metadata", return_value={"tagName": "v0.1.9", "targetCommitish": new_sha, "assets": []}),
                patch.object(deployer, "download_and_verify_release", side_effect=fake_download),
                patch.object(deployer, "_systemctl_is_active", return_value=True),
                patch.object(deployer, "_systemctl_stop"),
                patch.object(deployer, "_systemctl_start"),
                patch.object(deployer, "run_live_health_gate", side_effect=fake_health_gate),
                patch.object(deployer, "_resume_control_api", side_effect=lambda: resumed.append(True) or True),
            ):
                res = deployer.deploy_release(force=True)  # Explicit switch despite the busy fixture.

            self.assertFalse(res["ok"])
            self.assertEqual(res["action"], "rolled_back")
            # Symlink must be back on old_dir
            self.assertEqual((opt_root / "current").resolve(), old_dir.resolve())
            # Failed tag quarantined
            st = deployer.load_state()
            self.assertIn("v0.1.9", st["failed_tags"])
            self.assertTrue(st["failed_tags"]["v0.1.9"]["rolled_back"])
            # Watchdog spool event written
            spool_files = list(spool_dir.glob("*.json"))
            self.assertEqual(len(spool_files), 1)
            sp_data = json.loads(spool_files[0].read_text())
            self.assertEqual(sp_data["source"], "auto-deploy:rollback")
            self.assertIn("v0.1.9", sp_data["error_summary"])
            # Control resumed after rollback
            self.assertEqual(resumed, [True])
            # Stale agent ID cleared
            st_ctl = json.loads(status_json.read_text())
            self.assertEqual(st_ctl["subprojects"][0]["paseo_agent_id"], "")

            # Subsequent poll must skip quarantined tag instead of looping
            with patch.object(deployer, "fetch_release_metadata", return_value={"tagName": "v0.1.9", "targetCommitish": new_sha, "assets": []}):
                res2 = deployer.deploy_release()
            self.assertTrue(res2["ok"])
            self.assertEqual(res2["action"], "skipped")
            self.assertEqual(res2["reason"], "quarantined_failed_tag")

    def test_successful_deploy_and_manual_rollback(self):
        with tempfile.TemporaryDirectory() as td:
            _, opt_root, old_dir, _, _, _, deployer = self._make_env(td)
            new_sha = "abcdef1234567890abcdef1234567890abcdef12"

            def fake_download(tag, stage_dir):
                _make_release_bundle(
                    stage_dir,
                    asset_name=deployer.asset_name,
                    commit_sha=new_sha,
                    payload=_make_fake_elf_bytes(183),
                )
                return self._extract_bundle(stage_dir, deployer.asset_name), new_sha

            with (
                patch.object(deployer, "fetch_release_metadata", return_value={"tagName": "v0.1.10", "targetCommitish": new_sha, "assets": []}),
                patch.object(deployer, "download_and_verify_release", side_effect=fake_download),
                patch.object(deployer, "_systemctl_is_active", return_value=True),
                patch.object(deployer, "_systemctl_stop"),
                patch.object(deployer, "_systemctl_start"),
                patch.object(deployer, "run_live_health_gate", return_value={"daemon_pid": 999}),
                patch.object(deployer, "_control_json", return_value={
                    "log_dir": str(deployer.status_json.parent), "global_run_state": "running",
                    "counts": {"total": 1, "running": 0, "swarm_active": 0},
                    "model_pool": {"managed_externally": True, "local_active": 0},
                    "subprojects": [{"status": "pending", "elapsed_running": False}],
                }) as control_status,
                patch.object(deployer, "_resume_control_api", return_value=True) as resume,
            ):
                res = deployer.deploy_release()
            self.assertEqual(control_status.call_count, 2)
            resume.assert_called_once_with()

            self.assertTrue(res["ok"])
            self.assertEqual(res["action"], "deployed")
            new_dir = (opt_root / "v0.1.10-abcdef1").resolve()
            self.assertEqual((opt_root / "current").resolve(), new_dir)

            # Now verify manual rollback goes cleanly back to old_dir
            with (
                patch.object(deployer, "_systemctl_is_active", return_value=True),
                patch.object(deployer, "_systemctl_stop"),
                patch.object(deployer, "_systemctl_start"),
                patch.object(deployer, "run_live_health_gate", return_value={"daemon_pid": 888}),
                patch.object(deployer, "_resume_control_api", return_value=True),
            ):
                rb = deployer.manual_rollback()
            self.assertTrue(rb["ok"])
            self.assertEqual((opt_root / "current").resolve(), old_dir.resolve())

    def _extract_bundle(self, stage_dir: Path, asset_name: str) -> Path:
        out = stage_dir / "extracted"
        out.mkdir(exist_ok=True)
        with tarfile.open(stage_dir / asset_name, "r:gz") as tf:
            tf.extractall(out)
        p = out / "rust-paseo"
        os.chmod(p, 0o755)
        return p


if __name__ == "__main__":
    unittest.main()
