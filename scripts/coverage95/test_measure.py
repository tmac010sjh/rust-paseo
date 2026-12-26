import json
import os
from pathlib import Path
import tempfile
import unittest

from build import artifact_path, release_harnesses
from common import FLAGS, PROFILE_PATTERN, Invalid, ROOT, Tools, counts, run, workspace
from execute import counterless_bin, isolated_env, suite
from measure import file_counts, parse_show, show
from probe import probe
from verify import options


class Accounting(unittest.TestCase):
    def test_production_mask_and_or_not_sum(self):
        source = ROOT / 'sdk/rust/src'
        header = f'{source}/lib.rs:\n'
        production = header + '''    1|      0|fn choose(x: bool) { if x {} }
  |  Branch (1:25): [True: 0, False: 0]
    2|      0|fn unused(x: bool) { if x {} }
  |  Branch (2:25): [Folded - Ignored]
'''
        tests = production.replace('1|      0', '1|      1') + '''  |  Branch (1:25): [True: 0, False: 17]
  |  Branch (1:25): [True: 2, False: 0]
    3|      1|#[test] fn test_fn() { if true {} }
  |  Branch (3:27): [True: 1, False: 0]
'''
        path = source / 'lib.rs'
        mask = parse_show(production, source)[path]
        result = file_counts(mask, parse_show(tests, source)[path])
        self.assertEqual(result['c0'], counts(1, 2))
        self.assertEqual(result['c1'], counts(2, 2))
        self.assertEqual(result['missing_lines'], [2])
        self.assertEqual(result['folded_branches'], [(2, 25)])
        self.assertEqual(result['excluded_nonproduction_lines'], [3])
        with self.assertRaisesRegex(Invalid, 'lost production'):
            file_counts(mask, parse_show(header + '    2|      1|fn unused() {}', source)[path])

    def test_partly_folded_matches_real_llvm_branch_summary(self):
        with workspace() as tmp:
            tools = Tools()
            source = tmp / 'main.rs'
            source.write_text('fn main(){let x = std::env::args().len(); '
                              'if true || x==1 {} if false && x>0 {} }\n')
            exe = tmp / 'sample'
            run(tools.rustc, '--crate-name', 'sample', source, *FLAGS, '-o', exe,
                cwd=tmp, env=dict(os.environ, RUSTC_BOOTSTRAP='sample'), strict=True)
            run(exe, cwd=tmp, env={'LLVM_PROFILE_FILE': str(tmp / PROFILE_PATTERN)}, strict=True)
            profile = tmp / 'run.profdata'
            tools.merge(list(tmp.glob('*.profraw')), profile)
            for option, hits in [('--empty-profile', 0), (f'--instr-profile={profile}', 2)]:
                data = json.loads(run(tools.cov, 'export', option, exe, strict=True))
                summary = data['data'][0]['files'][0]['summary']['branches']
                self.assertEqual((summary['covered'], summary['count']), (hits, 2))
                text = run(tools.cov, 'show', '--show-branches=count', '--show-instantiations=false',
                           '--use-color=false', option, exe, strict=True)
                view = parse_show(f'{source}:\n{text}', tmp)[source]
                if not hits:
                    mask = view
                result = file_counts(mask, view)
                self.assertEqual(result['c1'], counts(hits, 2))
                self.assertEqual(result['folded_outcomes'], [[1, 46, 'false'], [1, 65, 'true']])
                self.assertEqual(len(result['folded_branches']), 2)
                self.assertEqual(len(result['missing_outcomes']), 2 - hits)
            with self.assertRaisesRegex(Invalid, 'branch counts unavailable'):
                parse_show(f'{source}:\n  |  Branch (1:46): [True: 0, unknown]', tmp)

    def test_llvm_relative_fixture_only_in_test_view(self):
        with workspace() as tmp:
            tools = Tools()
            src = tmp / 'crates/sample/src'
            src.mkdir(parents=True)
            fixture = tmp / 'tests/fixtures/sample.rs'
            fixture.parent.mkdir(parents=True)
            fixture.write_text('pub fn value() -> bool { true }\n')
            (src / 'code.rs').write_text('pub fn code(x: bool) -> u8 { if x { 1 } else { 2 } }\n')
            (src / 'main.rs').write_text(
                '#[path="../../../tests/fixtures/sample.rs"] mod fixture;\nmod code;\n'
                'fn main() { assert_eq!(code::code(fixture::value()), 1); }\n')
            exe = tmp / 'sample'
            run(tools.rustc, '--crate-name', 'sample', src / 'main.rs', *FLAGS, '-o', exe,
                cwd=tmp, env=dict(os.environ, RUSTC_BOOTSTRAP='sample'), strict=True)
            with self.assertRaisesRegex(Invalid, 'unexpected coverage file'):
                show(tools, [exe], src)
            view = show(tools, [exe], src, fixtures={fixture})
            self.assertEqual(set(view), {src / 'code.rs', src / 'main.rs'})
            self.assertEqual(len(view[src / 'code.rs'].outcomes), 2)
            with self.assertRaisesRegex(Invalid, 'duplicate'):
                parse_show(f'{fixture}:\n{fixture}:', src, {fixture})
            with self.assertRaisesRegex(Invalid, 'empty LLVM export'):
                parse_show(f'{fixture}:', src, {fixture})

    def test_empty_bin_libtest_must_have_maps_but_no_counters(self):
        with workspace() as tmp:
            tools = Tools()
            source = tmp / 'main.rs'
            source.write_text('fn main() { if std::env::args().len() > 1 { println!("ok"); } }\n')
            binary, harness = tmp / 'sample', tmp / 'unit'
            for exe, args in [(binary, []), (harness, ['--test'])]:
                run(tools.rustc, '--crate-name', 'sample', source, *args, *FLAGS, '-o', exe,
                    cwd=tmp, env=dict(os.environ, RUSTC_BOOTSTRAP='sample'), strict=True)
            env = isolated_env(tmp, tmp)
            env['LLVM_PROFILE_FILE'] = str(tmp / PROFILE_PATTERN)
            result = suite('bin:sample', harness, env)
            self.assertFalse(list(tmp.glob('*.profraw')))
            bins = {'sample': binary}
            self.assertTrue(counterless_bin('bin:sample', harness, result, bins))
            self.assertFalse(counterless_bin('lib:sample', harness, result, bins))
            self.assertFalse(counterless_bin('bin:missing', harness, result, bins))
            self.assertFalse(counterless_bin('bin:sample', harness, dict(result, passed=1), bins))
            self.assertFalse(counterless_bin('bin:sample', harness, dict(result, ignored=1), bins))
            self.assertFalse(counterless_bin('bin:sample', binary, result, bins))
            run(binary, 'arg', cwd=tmp, env=env, strict=True)
            tools.merge(list(tmp.glob('*.profraw')), tmp / 'real.profdata')

    def test_failed_lifecycle_is_fatal_and_redacted(self):
        with workspace() as tmp:
            source, exe = tmp / 'lifecycle.rs', tmp / 'harness'
            source.write_text('''
#[test] fn startup() {
    panic!("CLI failed: {}", r#"{
  "error": {
    "code": "DAEMON_NOT_READY",
    "message": "private-text",
    "details": {"code": "STOP_NOT_CONFIRMED"}
  }
}"#);
}
#[test] fn other() {
    panic!("CLI failed: {}", r#"{"error":{"code":"PRIVATE_VALUE"}}"#);
}
''')
            run(Tools().rustc, '--test', source, '-o', exe, cwd=tmp, strict=True)
            with self.assertRaisesRegex(Invalid, 'failed \\(101\\)') as failure:
                suite('test:lifecycle', exe, isolated_env(tmp, tmp))
            message = str(failure.exception)
            self.assertIn('DAEMON_NOT_READY', message)
            self.assertIn('unknown', message)
            for private in ('private-text', 'PRIVATE_VALUE', 'STOP_NOT_CONFIRMED', str(tmp)):
                self.assertNotIn(private, message)

    def test_reject_empty_stale_or_external_objects(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            obj = base / 'obj'
            obj.touch()
            with self.assertRaises(Invalid):
                artifact_path(obj, base, 0)
            obj.write_bytes(b'x')
            os.utime(obj, (1, 1))
            with self.assertRaises(Invalid):
                artifact_path(obj, base, 2_000_000_000)
            with self.assertRaises(Invalid):
                artifact_path(obj, base / 'other', 0)

    def test_retire_only_run_private_harnesses(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cache = root / 'cargo/debug/incremental'
            cache.mkdir(parents=True)
            harness = root / 'cargo/test'
            other = root / 'other'
            for path in (harness, other, cache / 'obj'):
                path.write_bytes(b'test')
            with self.assertRaisesRegex(Invalid, 'scope'):
                release_harnesses({'first': harness, 'second': other}, root)
            self.assertTrue(harness.is_file())
            self.assertEqual(release_harnesses({'first': harness}, root), 4)
            self.assertFalse(harness.exists() or cache.exists())
            self.assertEqual(other.read_bytes(), b'test')

    def test_real_probe_and_llvm_rejects_bad_data(self):
        with workspace() as tmp:
            tools = Tools()
            result = probe(tools, tmp)
            self.assertEqual(result['default_both']['if/else'], counts(0, 0))
            self.assertEqual(result['branch_one']['if/else'], counts(1, 2))
            self.assertEqual(result['branch_both']['if/else'], counts(2, 2))
            self.assertEqual(result['unmapped_constructs'], ['match', '?'])
            invalid = tmp / 'invalid.profraw'
            invalid.write_bytes(b'invalid')
            with self.assertRaises(Invalid):
                tools.merge([invalid], tmp / 'invalid.profdata')

    def test_selection(self):
        self.assertIsNone(options(['check']).crate)
        args = options(['check', '--crate', 'paseo-pty', '--crate', 'paseo-client'])
        self.assertEqual(args.crate, ['paseo-pty', 'paseo-client'])
        self.assertEqual((args.min_c0, args.min_c1), ('95', '95'))


if __name__ == '__main__':
    unittest.main()
