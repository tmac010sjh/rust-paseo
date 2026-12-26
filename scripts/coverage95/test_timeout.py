"""Exercise both watchdogs with one real serial rustc --test executable."""

import os
import time
import unittest

from common import FLAGS, PROFILE_PATTERN, Invalid, Tools, run, workspace
from execute import isolated_env, suite


class SuiteTimeout(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        tmp = cls.enterClassContext(workspace())
        source = tmp / 'watchdog.rs'
        source.write_text('''
use std::{io::Write, thread::sleep, time::Duration};

#[test] fn first() {
    // A second invocation with the same home must fail.
    std::fs::File::create_new("invoked").unwrap();
}
#[test] fn second() {
    if std::env::var_os("STALL").is_some() {
        let mut child = std::process::Command::new("sh")
            .args(["-c", "sleep 1.6; touch leaked"]).spawn().unwrap();
        for _ in 0..40 {
            writeln!(std::io::stderr(), "private-text").unwrap();
            sleep(Duration::from_millis(100));
        }
        child.wait().unwrap();
    }
}
''' + ''.join(f'#[test] fn step_{i}() {{ sleep(Duration::from_millis(250)); }}\n'
            for i in range(8)))
        cls.exe = tmp / 'watchdog'
        run(Tools().rustc, '--crate-name', 'watchdog', '--test', source, *FLAGS, '-o', cls.exe,
            cwd=tmp, env=dict(os.environ, RUSTC_BOOTSTRAP='watchdog'), strict=True)

    def setUp(self):
        self.home = self.exe.parent / self._testMethodName
        self.home.mkdir()
        self.env = isolated_env(self.home, self.home)
        self.env['LLVM_PROFILE_FILE'] = str(self.home / PROFILE_PATTERN)

    def test_progress_beyond_idle_limit(self):
        result = suite('lib:paseo_daemon', self.exe, self.env, seconds=8, idle_seconds=1)
        self.assertEqual(result, {'passed': 10, 'ignored': 0})
        self.assertEqual(len(list(self.home.glob('*.profraw'))), 1)

    def test_progress_never_extends_total_limit(self):
        with self.assertRaisesRegex(Invalid, r'timed out \(total\): completed=[1-9]'):
            suite('lib:paseo_daemon', self.exe, self.env, seconds=1.5, idle_seconds=1)

    def test_output_without_progress_kills_group_and_redacts(self):
        self.env['STALL'] = '1'
        with self.assertRaisesRegex(Invalid, r'timed out \(no progress\): completed=1,') as caught:
            suite('lib:paseo_daemon', self.exe, self.env, seconds=8, idle_seconds=1)
        self.assertNotIn('private-text', str(caught.exception))
        self.assertNotIn(str(self.home), str(caught.exception))
        time.sleep(1)
        self.assertFalse((self.home / 'leaked').exists())


if __name__ == '__main__':
    unittest.main()
