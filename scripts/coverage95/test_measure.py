import os
from pathlib import Path
import tempfile
import unittest

from build import artifact_path, release_harnesses
from common import Invalid, ROOT, Tools, counts, workspace
from measure import file_counts, parse_show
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
