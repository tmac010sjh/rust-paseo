"""Check root help syntax and filesystem effects on both real Node versions."""

import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

from scripts.product_cases.extensions import profiles
from scripts.product_cases.extensions.node_batch import node_batch
from scripts.product_cases.extensions.reverse import Gap
from scripts.product_cases.extensions.root_probe import compare, node_commands, root_help, rust_commands


class RootProbe(unittest.TestCase):
    def test_public_catalog_in_a_fresh_process_uses_the_batch_node(self):
        original = os.environ['PATH']
        git = shutil.which('git')
        with node_batch() as node:
            self.assertEqual(shutil.which('git'), git)
            # Exercise run.py's own imports and all live exports, including WS.
            child = subprocess.run(
                [sys.executable, '-B', '-c',
                 'import run; (node, _), plan = run.load(); '
                 'assert any(r["behavior_id"].startswith("ws:") for r in plan); print(node)'],
                cwd=profiles.HERE.parent, capture_output=True, text=True, check=True, timeout=390)
            self.assertTrue(node.samefile(child.stdout.strip()))
        self.assertEqual(os.environ['PATH'], original)

    def test_empty_home_cannot_hide_root_help_writes(self):
        hook = Path(self.enterContext(tempfile.TemporaryDirectory())) / 'on-exit.cjs'
        batch_node = self.enterContext(node_batch())
        for old in (False, True):
            (node, base), tree = profiles.verify_sources(profiles.reviewed_snapshot(old), legacy=old)
            self.assertTrue(Path(node).samefile(batch_node), 'export selected the queued Node wrapper')
            cli = base / 'cli/dist/index.js'
            original = root_help(node, cli)
            visible = [c['path'][0] for c in tree['commands'] if len(c['path']) == 1 and not c['hidden']]
            root, = [c for c in tree['commands'] if not c['path']]
            self.assertEqual(node_commands(original), [*visible, root['helpCommand']])
            for name, change in (
                    ('mode', 'fs.chmodSync(home, 0o500)'),
                    ('replace', 'fs.renameSync(home, home + ".old"); fs.mkdirSync(home, {mode: 0o700}); '
                                'fs.rmdirSync(home + ".old")'),
                    ('sibling', 'fs.mkdirSync(home + ".tmp"); fs.rmdirSync(home + ".tmp")'),
                    ('transient', 'fs.writeFileSync(home + "/extra", ""); fs.unlinkSync(home + "/extra")')):
                hook.write_text('const fs = require("node:fs"), home = process.env.PASEO_HOME;\n'
                                'process.on("exit", () => { ' + change + ' });\n')
                with self.subTest(legacy=old, change=name), self.assertRaisesRegex(RuntimeError, 'writes'):
                    root_help(node, '--require', hook, cli)
            self.assertTrue(root_help(node, cli) == original, 'root help changed on clean retry')

    def test_command_table_must_belong_to_one_root_usage(self):
        for parse, root, body in (
                (node_commands, 'paseo [options] [command]', ''),
                (rust_commands, 'rust-paseo [OPTIONS] <COMMAND>', '\nOptions:\n  -h, --help  Print help\n')):
            table = '\nCommands:\n  script  Manage scripts\n' + body
            usage = 'Usage: ' + root + '\n'
            self.assertEqual(parse(usage + table), ['script'])
            child = usage.replace(' [', ' script [', 1)
            for name, header in (('child', child), ('duplicate', usage + usage)):
                with self.subTest(parser=parse.__name__, shape=name), self.assertRaises(ValueError):
                    parse(header + table)

    def test_wrapped_description_cannot_hide_another_usage_or_command_table(self):
        for parse, usage, options in (
                (node_commands, 'paseo [command]', ''),
                (rust_commands, 'rust-paseo <COMMAND>', '\nOptions:\n  -h, --help  Print help\n')):
            header = f'Usage: {usage}\n\nCommands:\n  script  Manage scripts\n'
            wrapped = '          Usage notes: across workspaces\n'
            self.assertEqual(parse(header + wrapped + options), ['script'])
            for name, extra in (('usage', 'Usage: untrusted-output [command]'),
                                ('spaced-usage', 'Usage : untrusted-output [command]'),
                                ('commands', 'Commands:  \n          untrusted-output  New'),
                                ('tabbed-commands', 'Commands\t:\n          untrusted-output  New')):
                with self.subTest(parser=parse.__name__, shape=name):
                    with self.assertRaises(ValueError) as error:
                        parse(header + '          ' + extra + '\n' + options)
                    self.assertNotIn('untrusted-output', str(error.exception))

    def test_rust_command_not_in_node_or_old_core_is_seen(self):
        node = "Usage: paseo [command]\n\nCommands:\n  ls [options]  List\n  speech  Speech\n"
        rust = ("Usage: rust-paseo <COMMAND>\n\nCommands:\n  ls  List\n  surprise  New\n"
                "\nOptions:\n  -h, --help  Print help\n")
        self.assertEqual(compare(node_commands(node), rust_commands(rust)), [
            Gap("command", "speech", "node_only"),
            Gap("command", "surprise", "rust_only"),
        ])

    def test_visible_alias_cannot_vanish_in_a_name_only_comparison(self):
        node = ("Usage: paseo [command]\n\nCommands:\n  send [options] <id> [prompt]  Send\n"
                "                                a message\n")
        rust = ("Usage: rust-paseo <COMMAND>\n\nCommands:\n  send  Send a message\n"
                "\nOptions:\n  -h, --help  Print help\n")
        self.assertEqual(node_commands(node), ["send"])
        self.assertEqual(rust_commands(rust), ["send"])
        for parse, text in ((node_commands, node.replace("send ", "send | post ")),
                            (rust_commands, rust.replace("message", "message [aliases: post]"))):
            with self.subTest(parser=parse.__name__), self.assertRaises(ValueError):
                parse(text)

    def test_unknown_help_shape_is_not_silently_filtered(self):
        usage = "Usage: paseo [command]\n"
        for text in ("", usage, usage + "Commands:\n", usage + "Commands:\n  ls|list  List\n",
                     usage + "Commands:\n  ls  List\n  ls  Duplicate\n"):
            with self.subTest(text=text), self.assertRaises(ValueError):
                node_commands(text)

    def test_rust_root_preserves_display_order_and_rejects_leaf_help(self):
        options = "Options:\n  -h, --help  Print help\n"
        root = ("Usage: rust-paseo <COMMAND>\n\nCommands:\n"
                "  terminal  Manage terminals\n  script    Manage scripts\n\n" + options)
        with self.subTest(shape='root'):
            self.assertEqual(rust_commands(root), ['terminal', 'script'])
        prefix = "Preview\n\nCommands:\n  script    First\n  terminal  Second\n\n"
        with self.subTest(shape='duplicate'), self.assertRaisesRegex(ValueError, 'root command list'):
            rust_commands(prefix + root)
        with self.subTest(shape='leaf'), self.assertRaisesRegex(ValueError, 'root command list'):
            rust_commands("Usage: rust-paseo [OPTIONS]\n\n" + options)

    def test_malformed_help_diagnostics_do_not_repeat_untrusted_lines(self):
        for parse, usage in ((node_commands, 'paseo [command]'), (rust_commands, 'rust-paseo <COMMAND>')):
            text = (f'Usage: {usage}\n\nCommands:\n  ls  List\nuntrusted-output\n\n'
                    'Options:\n  -h, --help  Print help\n')
            with self.subTest(parser=parse.__name__):
                with self.assertRaises(ValueError) as error:
                    parse(text)
                self.assertNotIn('untrusted-output', str(error.exception))

    def test_same_names_different_description(self):
        from scripts.product_cases.extensions.root_probe import summary
        help_text = 'Usage: paseo [command]\n\nCommands:\n  ls  List\n'
        left = summary(help_text, node_commands)
        right = summary(help_text.replace('List', 'List all'), node_commands)
        self.assertEqual(left['names'], right['names'])
        self.assertNotEqual(left['stdout_sha256'], right['stdout_sha256'])
