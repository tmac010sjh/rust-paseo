"""Terminal and script help are public by default. Check the offline override separately."""
import hashlib
import os
from pathlib import Path
import re
import subprocess
import tempfile
import unittest

from scripts.product_cases.extensions import aliases, audit, evidence, ledger, placements, profiles
from scripts.product_cases.extensions.node_batch import node_batch
from scripts.product_cases.extensions.test_placements import TERMINAL_PATHS
from oracle import isolated_env

STYLE = 'RUST_PASEO_HELP_STYLE'
EXTRA = {'--format', '--no-color', '--no-headers', '--quiet', '--version'}


def flags(text):
    return re.findall(r'^  (?:-., )? *(--[a-z][a-z0-9-]*)\b', text, re.M)


def help_output(program, args, style=None):
    with tempfile.TemporaryDirectory(prefix='rp13l-terminal-help-') as tmp:
        root = Path(tmp)
        home = root / 'home'
        home.mkdir(mode=0o700)
        before = aliases.directory_stamp(home)
        env = dict(isolated_env(home), PATH=str(home))
        if style is not None:
            env[STYLE] = style
        result = subprocess.run([*profiles.isolated_program(program), '--home', './home', *args],
                                cwd=root, env=env, stdin=subprocess.DEVNULL, capture_output=True, timeout=15)
        if result.returncode or result.stderr or not result.stdout or not aliases.unchanged(home, before):
            raise ValueError('unexpected help exit, output or side effects: ' + ' '.join(args))
        return result.stdout


class TerminalHelp(unittest.TestCase):
    def setUp(self):
        self.enterContext(node_batch())

    @unittest.skipUnless(os.environ.get('RP13L_TEST_CLI'), 'requires staged CLI')
    def test_repeated_home_selectors(self):
        """Compare complete invocations. Never inject a third selector into a two-selector case."""
        cli = Path(os.environ['RP13L_TEST_CLI']).resolve(strict=True)
        before = profiles.file_hash(cli)
        error = hashlib.sha256(b'Error: Conflicting duplicate --home selectors.\n').hexdigest()
        refusal = dict(exit=1, clean=True, stdout=placements.EMPTY, stderr=error)
        for version, old in ((profiles.VERSION, False), (profiles.LEGACY_VERSION, True)):
            folder = profiles.CATALOG / 'legacy' if old else profiles.CATALOG
            (node, base), _ = profiles.verify_sources(profiles.read(folder / 'snapshot.json'), legacy=old)
            program = [node, base / 'cli/bin/paseo']
            references = {}
            for cid, args in placements.selector_plan(version):
                with self.subTest(case_id=cid):
                    group = 'script' if 'script' in args else 'terminal'
                    if group not in references:
                        reference = aliases.observe(program, [group, 'ls', '--help'])
                        self.assertTrue(placements.success(reference))
                        references[group] = reference
                    left = aliases.observe_argv(program, args)
                    right = aliases.observe_argv([cli], args)
                    leaf = args[args.index('ls') + 1:]
                    conflict = './other' in leaf and leaf.count('--home') == 2
                    self.assertEqual(left, refusal if conflict else references[group])
                    self.assertEqual(right, left, f'{cid} differs in {evidence.delta(left, right)}')
        self.assertEqual(profiles.file_hash(cli), before)

    def test_empty_home_does_not_hide_parser_writes(self):
        args = ['terminal', 'ls', '--format=cli', '--help']
        hook = Path(self.enterContext(tempfile.TemporaryDirectory())) / 'write.cjs'
        for version, legacy in ((profiles.VERSION, False), (profiles.LEGACY_VERSION, True)):
            folder = profiles.CATALOG / 'legacy' if legacy else profiles.CATALOG
            (node, base), _ = profiles.verify_sources(profiles.read(folder / 'snapshot.json'), legacy=legacy)
            program = [node, base / 'cli/bin/paseo']
            clean = aliases.observe(program, args)
            self.assertTrue(placements.success(clean))
            self.assertTrue(help_output(program, args).startswith(b'Usage: paseo terminal ls '))
            # Keep the real CLI output intact. Only the isolated directory changes on exit.
            for change, operation in (
                    ('mode', 'fs.chmodSync(home, 0o500)'),
                    ('replace', 'fs.renameSync(home, home + ".old"); fs.mkdirSync(home, {mode: 0o700}); '
                                'fs.rmdirSync(home + ".old")'),
                    ('transient', 'fs.writeFileSync(home + "/extra", ""); fs.unlinkSync(home + "/extra")'),
                    ('sibling', 'fs.mkdirSync(home + ".tmp"); fs.rmdirSync(home + ".tmp")')):
                hook.write_text('const fs = require("node:fs"), home = process.env.PASEO_HOME;\n'
                                'process.on("exit", () => { ' + operation + ' });\n')
                modified = [node, '--require', hook, program[1]]
                cid = evidence.case_id(version, 'help.terminal.ls.disk.' + change)
                with self.subTest(case_id=cid, probe='alias'):
                    self.assertEqual(aliases.observe(modified, args), dict(clean, clean=False))
                with self.subTest(case_id=cid, probe='help'), self.assertRaisesRegex(ValueError, 'side effects'):
                    help_output(modified, args)
            self.assertEqual(aliases.observe(program, args), clean)

    @unittest.skipUnless(os.environ.get('RP13L_TEST_CLI'), 'requires staged CLI')
    def test_default_explicit_invalid_and_retry(self):
        cli = Path(os.environ['RP13L_TEST_CLI']).resolve(strict=True)
        before = profiles.file_hash(cli)
        for version, static in audit.registrations().items():
            old = version == profiles.LEGACY_VERSION
            folder = profiles.CATALOG / 'legacy' if old else profiles.CATALOG
            (node, base), _ = profiles.verify_sources(profiles.read(folder / 'snapshot.json'), legacy=old)
            node_options = ledger.positions(static['groups'], 'option', 'node')
            references = {}
            for path in TERMINAL_PATHS:
                args = [*path.split('.'), '--help']
                reference = None
                for step, style in (('default', None), ('offline', 'clap'), ('invalid', 'CLAP'), ('retry', None)):
                    cid = evidence.case_id(version, f'help.{path}.{step}')
                    with self.subTest(case_id=cid):
                        left = help_output([node, base / 'cli/bin/paseo'], args, style)
                        right = help_output([cli], args, style)
                        if step == 'default':
                            references[path] = reference = left
                            self.assertTrue(left.startswith(('Usage: paseo ' + path.replace('.', ' ') + ' ').encode()))
                        self.assertEqual(left, reference)
                        if step != 'offline':
                            self.assertEqual(right, left)
                            continue
                        self.assertNotEqual(right, left)
                        text = right.decode()
                        self.assertIn('Usage: rust-paseo ' + path.replace('.', ' ') + ' ', text)
                        self.assertIn('[default: table]', text)
                        expected = {k.split(':')[1] for k in node_options if k.startswith(path + ':')}
                        self.assertCountEqual(flags(text), expected | EXTRA)
            # With --help, -V selects the version only on Rust. Neither spelling
            # of the format option establishes success of a terminal action.
            for cid, args in placements.terminal_plan(version):
                with self.subTest(case_id=cid):
                    default = references['.'.join(args[:-2])]
                    left = help_output([node, base / 'cli/bin/paseo'], args)
                    right = help_output([cli], args)
                    self.assertEqual(left, (version + '\n').encode() if args[-2] == '-v' else default)
                    self.assertEqual(right, b'0.21.0\n' if args[-2] in ('-v', '-V') else default)
        self.assertEqual(profiles.file_hash(cli), before)
