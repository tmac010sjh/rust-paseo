"""0.21.0 offline plugin requirement edits. No plugin code or daemon needed."""
from copy import deepcopy
import json
import re

from oracle import CATALOG, VERSION

ID_PATTERN = r'^[a-z][a-z0-9-]*$'
PLUGIN_ERRORS = {
    'plugin-absent': 'Plugin is not configured: not-set',
    'plugin-invalid-id': json.dumps([{
        'origin': 'string', 'code': 'invalid_format', 'format': 'regex',
        'pattern': f'/{ID_PATTERN}/', 'path': [],
        'message': f'Invalid string: must match pattern /{ID_PATTERN}/',
    }], indent=2),
}


def plugin_output(case):
    # The CLI projects enabled=true for an absent field, without persisting it.
    plugin = case['args'][6]
    record = case['before']['plugins'][plugin]
    return {'id': plugin, 'path': record['path'], 'enabled': record.get('enabled', True),
            'required': case['args'][5] == 'require'}


def plugin_cases():
    spec = json.loads((CATALOG / 'cli-plugin.json').read_bytes())
    fixture = spec['initial']
    starts = {'cli-plugin-empty': None, 'cli-plugin-edit': fixture}
    if (spec['upstream_version'] != VERSION or spec['journeys'].keys() != starts.keys()
            or fixture['daemon'] != {'relay': {'enabled': False}} or fixture['pluginsEnabled'] is not False
            or any('required' in p or p['source'] != 'directory' for p in fixture['plugins'].values())):
        raise ValueError('wrong offline plugin profile or unsafe fixture')
    seen = set()
    for journey, steps in spec['journeys'].items():
        before = starts[journey]
        if not steps:
            raise ValueError('empty plugin journey')
        for step, entry in enumerate(steps, 1):
            name, action, plugin = entry['scenario'], entry['action'], entry['id']
            if (action not in ('require', 'unrequire') or name in seen
                    or plugin not in ('alpha', 'beta-2', 'not-set', 'Bad-Id')):
                raise ValueError('unreviewed plugin action')
            seen.add(name)
            expected = 'plugin-saved'
            after = deepcopy(before)
            plugins = after['plugins'] if after else {}
            if not re.fullmatch(ID_PATTERN, plugin):
                expected = 'plugin-invalid-id'
            elif plugin not in plugins:
                expected = 'plugin-absent'
            elif action == 'require':
                plugins[plugin]['required'] = True
            else:
                plugins[plugin].pop('required', None)
            if (expected != entry['expect'] or (expected == 'plugin-absent' and plugin != 'not-set')
                    or entry['required'] != [key for key, p in plugins.items() if 'required' in p]):
                raise ValueError('plugin action contradicts reviewed state')
            links = ['config:persisted:plugins']
            if before:
                links += ['config:persisted:' + p for p in ('pluginsEnabled', 'daemon.relay.enabled', 'log.level')]
            yield {'case_id': f'rp13b.services.cli.plugin.{action}.{name}.v021.r1',
                   'domain': 'services', 'behavior_id': 'cli:plugin.' + action,
                   'driver': 'cli-plugin', 'related': links, 'journey': journey,
                   'step': step, 'boot': step, 'length': len(steps), 'scenario': name,
                   'args': ['--home', './home', '--format', 'json', 'plugin', action, plugin, '--offline'],
                   'assertion': 'rejection' if expected in PLUGIN_ERRORS else 'cli-plugin',
                   'expect': expected, 'before': before, 'after': after}
            before = after


def attach_cli_plugin(plan):
    index = {item['behavior_id']: item for item in plan}
    for case in plugin_cases():
        owner = index.get(case['behavior_id'])
        if (not owner or owner['domain'] != 'services' or 'option:--offline' not in owner['unimplemented']
                or any(link not in index for link in case['related'])):
            raise ValueError('detached offline plugin obligation')
        owner['cases'].append(case)
