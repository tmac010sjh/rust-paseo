"""Mutate inputs before discovery so equality of counts cannot hide a replacement."""
from copy import deepcopy
from pathlib import Path
import shutil
import tempfile
import unittest
from unittest.mock import patch

from scripts.product_cases.extensions import inventory as audit, profiles


class Mutations(unittest.TestCase):
    def setUp(self):
        self.cmd = dict(path=[], aliases=[], hidden=False, help_command=True, arguments=[
            dict(id='flag', long='flag', short=None, aliases=['old'], short_aliases=[],
                 values=[], hidden=False, defaults=['false'], action='SetTrue')])
        self.reg = dict(commands=[self.cmd], client=[['Client.request', 'fn request()']], sdk=[])

    def rejects_change(self, expected, actual):
        frozen = audit.freeze(expected, expected)
        with self.assertRaises(ValueError):
            audit.verify(frozen, expected, actual)
        with self.assertRaises(ValueError):
            audit.verify(frozen, actual, actual)

    def test_hidden_command(self):
        old = audit.registration(self.reg)
        self.reg['commands'].append(dict(self.cmd, path=['silent'], hidden=True))
        self.rejects_change(old, audit.registration(self.reg))

    def test_default_and_alias(self):
        for key, new in [('aliases', ['replacement']), ('defaults', ['true']), ('short', 'V')]:
            clone = deepcopy(self.reg)
            clone['commands'][0]['arguments'][0][key] = new
            self.rejects_change(audit.registration(self.reg), audit.registration(clone))

    def test_node_help_and_default_command_follow_commander(self):
        for folder in (profiles.CATALOG, profiles.CATALOG / 'legacy'):
            tree = profiles.read(folder / 'cli-tree.json')
            commands = {'.'.join(c['path']): c for c in tree['commands']}
            index = audit.node_cli(tree)
            self.assertEqual(index['option', 'terminal.capture:--help'], ['h', False])
            self.assertIs(index['cli', 'script'][2], True)
            self.assertIs(index['cli', 'script.start'][2], False)
            for path, field, value in (
                    ('terminal.capture', 'help', None), ('script.start', 'help', '-H, --help'),
                    ('terminal.send-keys', 'help', '-h, --assist'),
                    ('terminal', 'helpCommand', 'manual'), ('script', 'helpCommand', True),
                    ('script.ls', 'helpCommand', False), ('script', 'defaultCommand', 'start'),
                    ('terminal', 'defaultCommand', False), ('script.stop', 'defaultCommand', None)):
                command = commands[path].copy()
                if value is None:
                    del command[field]
                else:
                    command[field] = value
                with self.subTest(source=folder.name, path=path, field=field), self.assertRaisesRegex(
                        ValueError, 'Commander'):
                    audit.node_cli(dict(tree, commands=[command]))

    def test_node_alias_controls_follow_the_declared_option(self):
        for folder in (profiles.CATALOG, profiles.CATALOG / 'legacy'):
            tree = profiles.read(folder / 'cli-tree.json')
            commands = {'.'.join(c['path']): c for c in tree['commands']}
            index = audit.node_cli(tree)
            self.assertEqual(index['option', 'terminal:--version'], ['v', False])
            self.assertEqual(index['option', 'plugin.update:--version'], [None, False])
            self.assertEqual(index['default', 'script:--format'], ['table'])
            for path, ref, patch in (
                    ('terminal', '--version', dict(flags='-v, --release')),
                    ('terminal', '--version', dict(key='release')),
                    ('terminal', '--version', dict(flags='-v, --version <version>', required=True)),
                    ('script', '--format', dict(flags='-o, --output <format>')),
                    ('script', '--format', dict(flags='-o, --format [format]', required=False, optional=True)),
                    ('script', '--format', dict(required=1)),
                    ('script', '--format', dict(env='PASEO_FORMAT')),
                    ('script', '--format', dict(mandatory=True)),
                    ('terminal', '--version', dict(conflicts=['format'])),
                    ('plugin.update', '--version#2', dict(flags='--version', required=False))):
                # Commander interns declarations. Mutate just this use of the long name.
                copy = deepcopy(commands[path])
                extra = ref.partition('#')[0] + '#3'
                copy['options'][copy['options'].index(ref)] = extra
                options = {**tree['options'], extra: {**tree['options'][ref], **patch}}
                with self.subTest(source=folder.name, path=path, patch=patch), self.assertRaisesRegex(
                        ValueError, 'Commander'):
                    audit.node_cli(dict(commands=[copy], options=options))

    def test_terminal_and_script_inputs_keep_their_parser_contract(self):
        for folder in (profiles.CATALOG, profiles.CATALOG / 'legacy'):
            tree = profiles.read(folder / 'cli-tree.json')
            commands = {'.'.join(c['path']): c for c in tree['commands']}
            index = audit.node_cli(tree)
            self.assertEqual(index['positional', 'terminal.send-keys:1'], 'keys')
            self.assertEqual(index['positional', 'script.start:0'], 'name')
            for path, position, change in (
                    ('terminal', None, dict(action=True)),
                    ('script.ls', None, dict(action=False)),
                    ('terminal.create', None, dict(action=1)),
                    ('script.start', None, dict(excess=False)),
                    ('script', None, dict(unknown=True)),
                    ('terminal.ls', None, dict(positional=True)),
                    ('terminal.capture', None, dict(passThrough=True)),
                    ('script.start', 0, dict(required=False)),
                    ('script.stop', 0, dict(default='test')),
                    ('terminal.kill', 0, dict(required=1)),
                    ('terminal.send-keys', 0, dict(variadic=True)),
                    ('terminal.send-keys', 1, dict(variadic=False)),
                    ('terminal.send-keys', 1, dict(parser='0' * 64))):
                cmd = deepcopy(commands[path])
                target = cmd if position is None else cmd['args'][position]
                target.update(change)
                with self.subTest(source=folder.name, path=path, change=change), self.assertRaisesRegex(
                        ValueError, 'Commander'):
                    audit.node_cli(dict(tree, commands=[cmd]))

    def test_terminal_and_script_options_keep_their_local_constraints(self):
        for folder in (profiles.CATALOG, profiles.CATALOG / 'legacy'):
            tree = profiles.read(folder / 'cli-tree.json')
            commands = {'.'.join(c['path']): c for c in tree['commands']}
            audit.node_cli(tree)
            for path, flag, changes in (
                    ('terminal.ls', '--all', dict(conflicts=['workspace'])),
                    ('terminal.ls', '--all', dict(conflicts=['cwd'])),
                    ('terminal.create', '--name', dict(required=1)),
                    ('terminal.capture', '--start', dict(flags='--start [n]', required=False, optional=True)),
                    ('terminal.capture', '--scrollback', dict(preset=True)),
                    ('terminal.send-keys', '--literal', dict(key='raw')),
                    ('script.ls', '--workspace', dict(flags='--workspace <id>')),
                    ('script.start', '--cwd', dict(env='PASEO_CWD')),
                    ('script.stop', '--workspace', dict(mandatory=True))):
                cmd = commands[path]
                ref, = [r for r in cmd['options'] if r.partition('#')[0] == flag]
                spec = {**tree['options'][ref], **changes}
                with self.subTest(source=folder.name, path=path, flag=flag, changes=changes), self.assertRaisesRegex(
                        ValueError, 'Commander'):
                    audit.node_cli(dict(commands=[cmd], options={**tree['options'], ref: spec}))

    def test_terminal_and_script_keep_common_option_semantics(self):
        changes = {
            '--host': dict(parser='0' * 64),
            '--home': dict(required=False, optional=True, flags='--home [path]'),
            '--json': dict(preset=True),
            '--quiet': dict(env='PASEO_QUIET'),
            '--no-headers': dict(key='noHeaders'),
            '--no-color': dict(negate=False),
        }
        for folder in (profiles.CATALOG, profiles.CATALOG / 'legacy'):
            tree = profiles.read(folder / 'cli-tree.json')
            audit.node_cli(tree)
            checked = 0
            for cmd in tree['commands']:
                if cmd['path'][:1] not in (['terminal'], ['script']):
                    continue
                for ref in cmd['options']:
                    flag = ref.partition('#')[0]
                    if flag not in changes:
                        continue
                    # Mutate a single use, including the separate --json declaration on leaves.
                    spec = {**tree['options'][ref], **changes[flag]}
                    with self.subTest(source=folder.name, path=cmd['path'], option=ref):
                        with self.assertRaisesRegex(ValueError, 'Commander') as error:
                            audit.node_cli(dict(commands=[cmd], options={**tree['options'], ref: spec}))
                        self.assertIn('.'.join(cmd['path']) + ':' + flag, str(error.exception))
                    checked += 1
            self.assertEqual(checked, 36)

    def test_unregistered_event_and_route(self):
        src = 'match kind { "schedule/list" => reply("schedule/list/response", data) }'
        old = audit.literals(src)
        self.assertIn(('route', 'schedule/list'), old)
        self.assertIn(('emit', 'schedule/list/response'), old)
        self.rejects_change(old, audit.literals(src + ' json!({"type":"extra.event", "payload":{}})'))

    def test_script_event_constants_are_checked_at_emit_sites(self):
        source = (audit.DAEMON / 'workspace_scripts/mod.rs').read_text()
        old = audit.literals(source)
        self.assertIn(('emit', 'script_status_update'), old)
        named = 'const STATUS: &str = "script_status_update";\n' + source.replace('"script_status_update"', 'STATUS')
        self.assertEqual(audit.literals(named), old)
        for site in ('reply(EXTRA, data)', 'message(\n    EXTRA, data)', 'json!({"type": EXTRA})'):
            changed = named + '\nconst EXTRA: &str = "script.unexpected/event";\n' + site
            with self.subTest(site=site):
                actual = audit.literals(changed)
                self.assertEqual(actual, {**old, ('emit', 'script.unexpected/event'): True})
                self.rejects_change(old, actual)

    def test_constant_payloads_and_unresolved_event_names(self):
        source = '''
            const OTHER: &str = "not.an.event";
            reply("known", json!({"detail": OTHER}));
            message("known", OTHER);
        '''
        self.assertEqual(audit.literals(source), {('emit', 'known'): True})
        for declaration in ('', 'const TAG: &str = "one"; mod inner { const TAG: &str = "two"; }'):
            with self.subTest(declaration=declaration), self.assertRaisesRegex(ValueError, 'event constant'):
                audit.literals(source + declaration + 'reply(TAG, data)')

    def test_routes_and_events_after_test_modules_are_audited(self):
        before = audit.rust_sources()
        with tempfile.TemporaryDirectory() as tmp:
            daemon = shutil.copytree(audit.DAEMON, Path(tmp) / 'src')
            with (daemon / 'dispatch.rs').open('a') as source:
                source.write('''
#[cfg(test)]
mod fixture_tests {
    use super::*;
    fn fixture(kind: &str) -> Value {
        match kind {
            "fixture/request" => reply("fixture.event", json!({})),
            _ => unreachable!(),
        }
    }
}
#[cfg(test)]
mod empty_tests {}
fn added(kind: &str) -> Value {
    match kind {
        "added/request" => reply("added.event", json!({})),
        _ => unreachable!(),
    }
}
''')
            with patch.object(audit, 'DAEMON', daemon):
                after = audit.rust_sources()
        self.assertEqual(after.keys() - before.keys(), {('route', 'added/request'), ('emit', 'added.event')})
        self.rejects_change(before, after)

    def test_conditional_emits(self):
        src = '''
            reply(if kind == "list_request" { "list_response" }
                  else if old { "old.reply" } else { "new/reply" }, "payload");
            message(if changed { "delta" } else { "snapshot" }, json!({"note":"value"}));
            reply("fixed", if enabled { "on" } else { "off" });
        '''
        old = audit.literals(src)
        self.assertEqual({name for kind, name in old if kind == 'emit'},
                         {'list_response', 'old.reply', 'new/reply', 'delta', 'snapshot', 'fixed'})
        for change in (src.replace('old.reply', 'surprise'),
                       src.replace('else if old { "old.reply" }', ''),
                       src.replace('else { "snapshot" }', 'else if new { "extra" } else { "snapshot" }')):
            self.rejects_change(old, audit.literals(change))

    def test_incomplete_conditional_emits(self):
        for tag in ('if flag { dynamic() } else { "other" }',
                    'if flag { "first" } else if old { name } else { "other" }',
                    'if flag { "first" } else { dynamic() }',
                    'if flag { "first" }'):
            with self.subTest(tag=tag), self.assertRaisesRegex(ValueError, 'conditional'):
                audit.literals(f'reply({tag}, "payload")')

    def test_runtime_defaults_follow_their_constant_declarations(self):
        # Keep both Default implementations intact. Only the referenced value changes.
        with tempfile.TemporaryDirectory() as tmp:
            crates = Path(tmp)
            daemon = shutil.copytree(audit.DAEMON, crates / 'paseo-daemon/src')
            storage = crates / 'paseo-storage/src/lib.rs'
            storage.parent.mkdir(parents=True)
            shutil.copyfile(audit.CRATES / 'paseo-storage/src/lib.rs', storage)
            with patch.object(audit, 'DAEMON', daemon), patch.object(audit, 'CRATES', crates):
                audit.rust_sources()
                for path, name, old, new in (
                        (daemon / 'provider_runs.rs', 'PROVIDER_TOOL_IDLE_TIMEOUT',
                         'Duration::from_secs(450)', 'Duration::from_secs(451)'),
                        (storage, 'PROJECTED_TIMELINE_PAGE_BYTES', '2 * 1024 * 1024', '3 * 1024 * 1024')):
                    source = path.read_text()
                    self.assertEqual(source.count(old), 1)
                    path.write_text(source.replace(old, new))
                    with self.subTest(file=path.name), self.assertRaisesRegex(ValueError, 'default constant: ' + name):
                        audit.rust_sources()
                    path.write_text(source)

    def test_new_default_or_capability(self):
        old = {('features', 'queue'): True, ('defaults', 'queue'): False}
        self.rejects_change(old, {**old, ('defaults', 'queue'): 0})
        self.rejects_change(old, {**old, ('features', 'browser'): True})

    def test_duplicate_positions(self):
        self.reg['commands'].append(self.cmd)
        with self.assertRaises(ValueError):
            audit.registration(self.reg)

    def test_constant_pattern_guard_and_message_constructor(self):
        text = '''const OPEN: &str = "workspace.script.tunnel.open.request";
            matches!(kind, OPEN | "another")
            if request_type == "route/also" {}
            matches!(request["type"].as_str(), Some("one" | "two"))
            message("changed.event", data)'''
        leads = audit.literals(text)
        self.assertEqual({k for k, _ in leads}, {'route','emit'})
        self.assertEqual({n for _, n in leads}, {'workspace.script.tunnel.open.request',
                         'another', 'route/also', 'one', 'two', 'changed.event'})

    def test_position_ignores_flags_and_short_only_is_not_positional(self):
        self.cmd['arguments'].extend([dict(self.cmd['arguments'][0], long=None, short='x', aliases=[]),
                                      dict(self.cmd['arguments'][0], long=None, id='file')])
        index = audit.registration(self.reg)
        self.assertIn(('option','root:-x'), index)
        self.assertEqual(index['positional','root:0'], 'file')

    def test_indirect_mcp_registration(self):
        names = {name for kind, name in audit.rust_sources() if kind == 'mcp'}
        self.assertTrue({'list_schedules', 'pause_schedule', 'run_schedule_once', 'create_schedule',
                         'inspect_schedule', 'update_schedule', 'schedule_logs', 'delete_schedule',
                         'resume_schedule'} <= names)

    def test_help_style_is_a_runtime_switch(self):
        names = {name for kind, name in audit.rust_sources() if kind == 'env'}
        self.assertIn('RUST_PASEO_HELP_STYLE', names)
        self.assertNotIn('RUST_PASEO_TEST_STARTUP_LOG_FAILURE', names)

    def test_switches_after_a_test_module_are_not_discarded(self):
        source = '''
fn before() { env::var("PASEO_FIRST"); }
#[cfg(test)]
mod tests {
    fn test() { env::var("RUST_PASEO_FIXTURE"); }
}
fn after() { env::var_os("RUST_PASEO_LAST"); }
'''
        self.assertEqual(set(audit.rust_env(source)), {'PASEO_FIRST', 'RUST_PASEO_LAST'})
