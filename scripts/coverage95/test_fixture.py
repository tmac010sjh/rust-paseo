"""Exercise short-deadline fixture selection and a real Rust harness."""

import os
from pathlib import Path
import tempfile
import unittest

from build import package_test_command
from common import FLAGS, PACKAGES, PROFILE_PATTERN, Invalid, Tools, run, workspace
from execute import fixture_parent, isolated_env, suite, usable_runtime


class FixtureHome(unittest.TestCase):
    def test_only_daemon_optimizes_deadline_sensitive_dependencies(self):
        for package in PACKAGES:
            cmd = package_test_command(package, Path('Cargo.toml'))
            self.assertEqual(cmd[:5], ['test', '--no-run', '--tests', '-p', package])
            self.assertEqual(cmd[-2:], ['--manifest-path', 'Cargo.toml'])
            self.assertEqual(cmd[5:-2], [
                '--config', 'profile.test.package.bcrypt.opt-level=2',
                '--config', 'profile.test.package.blowfish.opt-level=2',
                '--config', 'profile.test.package.serde_json.opt-level=2',
                '--config', 'profile.test.package.tungstenite.opt-level=2',
            ] if package == 'paseo-daemon' else [])

    def test_selection_is_private_and_narrow(self):
        runtime = Path('/run/user') / str(os.getuid())
        tmp = Path('/tmp')
        expected = runtime if usable_runtime(runtime) else tmp
        for name in ('test:lifecycle', 'test:live'):
            self.assertEqual(fixture_parent('paseo-cli', name), expected)
            self.assertEqual(fixture_parent('paseo-storage', name), tmp)
        self.assertEqual(fixture_parent('paseo-cli', 'test:doctor'), tmp)
        for name in ('test:password_management', 'test:provider_startup'):
            self.assertEqual(fixture_parent('paseo-daemon', name), expected)
            self.assertEqual(fixture_parent('paseo-cli', name), tmp)
        self.assertEqual(fixture_parent('paseo-daemon', 'lib:paseo_daemon'), tmp)
        self.assertEqual(fixture_parent('paseo-daemon', 'test:password_admission'), tmp)
        with tempfile.TemporaryDirectory(dir=tmp) as home:
            base = Path(home)
            link = base / 'alias'
            self.assertFalse(usable_runtime(link))
            link.symlink_to(base)
            self.assertFalse(usable_runtime(link))
            shared = base / 'shared'
            shared.mkdir()
            shared.chmod(0o755)
            self.assertFalse(usable_runtime(shared))

    def test_startup_failure_only_reports_known_payload_category(self):
        with workspace() as disk:
            tools = Tools()
            src, exe = disk / 'provider_startup_tests.rs', disk / 'harness'
            src.write_text('''
mod provider_startup_tests {
    #[test] fn startup_pre_handshake_exit_preserves_safe_stderr_and_code() {
        let response = std::env::var("RESPONSE").unwrap();
        panic!("pi/exit: {response}");
    }
}
''')
            run(tools.rustc, '--edition=2024', '--test', src, '-o', exe, cwd=disk, strict=True)
            parent = fixture_parent('paseo-daemon', 'test:provider_startup')
            response = ('{"error":"Provider startup failed [io; correlation_id=private-id]",'
                        '"payload":{"error":"Provider startup failed [timeout; correlation_id=private-id]"}}')
            for message, expected in ((response, 'timeout'),
                                      (response.replace('timeout', 'private_label'), 'unknown'),
                                      (response.replace('payload', 'private'), 'unknown'),
                                      ('{private panicked at private.rs:1:2}', 'unknown')):
                with tempfile.TemporaryDirectory(prefix='home-', dir=parent) as home:
                    env = dict(isolated_env(Path(home), disk), RESPONSE=message)
                    with self.assertRaisesRegex(Invalid, f'startup_category={expected}$') as error:
                        suite('test:provider_startup', exe, env)
                    self.assertIn('failed (101)', str(error.exception))
                    for secret in ('private', 'correlation_id', 'payload', str(disk), home):
                        self.assertNotIn(secret, str(error.exception))

    def test_offline_peer_and_disk_profile_and_redacted_failure(self):
        with workspace() as disk:
            tools = Tools()
            src, exe = disk / 'live.rs', disk / 'harness'
            src.write_text('''
use std::{env, fs, os::unix::fs::PermissionsExt, os::unix::net::UnixListener};
#[test] fn structured() {
    let here = env::current_dir().unwrap();
    assert_eq!(here, env::temp_dir());
    assert_eq!(here, std::path::Path::new(&env::var_os("HOME").unwrap()));
    let _socket = UnixListener::bind(here.join("session.sock")).unwrap();
    let peer = here.join("peer");
    fs::write(&peer, "#!/bin/sh\nexit 0\n").unwrap();
    fs::set_permissions(&peer, fs::Permissions::from_mode(0o700)).unwrap();
    assert!(std::process::Command::new(&peer).status().unwrap().success());
    if env::var_os("FAIL").is_some() {
        eprintln!("private-peer-text");
        assert_eq!(6, 8, "two invalid runs get 3 attempts each; empty and timeout get one");
    }
}
''')
            run(tools.rustc, '--test', '--crate-name', 'live', src, *FLAGS, '-o', exe, cwd=disk,
                env=dict(os.environ, RUSTC_BOOTSTRAP='live'), strict=True)
            parent = fixture_parent('paseo-cli', 'test:live')
            for fail in (False, True):
                raw = disk / ('failure' if fail else 'success')
                raw.mkdir()
                with tempfile.TemporaryDirectory(prefix='home-', dir=parent) as home:
                    env = isolated_env(Path(home), disk)
                    env['LLVM_PROFILE_FILE'] = str(raw / PROFILE_PATTERN)
                    if fail:
                        env['FAIL'] = '1'
                        with self.assertRaisesRegex(Invalid, 'structured_prompts=6, expected=8') as error:
                            suite('test:live', exe, env)
                        for private in (home, str(disk), 'private-peer-text'):
                            self.assertNotIn(private, str(error.exception))
                    else:
                        self.assertEqual(suite('test:live', exe, env), {'passed': 1, 'ignored': 0})
                    self.assertFalse(list(Path(home).rglob('*.profraw')))
                self.assertFalse(Path(home).exists())
                profiles = list(raw.glob('*.profraw'))
                self.assertEqual(len(profiles), 1)
                if not fail:
                    tools.merge(profiles, disk / 'ok.profdata')


if __name__ == '__main__':
    unittest.main()
