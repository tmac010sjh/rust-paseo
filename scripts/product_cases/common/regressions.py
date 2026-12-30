"""Historical product outcomes from this checkout, separate from Node exports."""
import hashlib
import json
import re

from oracle import CATALOG, LEGACY_VERSION, VERSION
from history_sources import archived_sources
import prompt_file
import restart_inspect

PRDS = CATALOG.parents[2] / 'docs/prd'


def sources():
    found = archived_sources(CATALOG)
    for path in PRDS.glob('bug-*.md'):
        if path.is_symlink() or not path.is_file():
            raise ValueError('historical source must be a regular file')
        found[path.name] = hashlib.sha256(path.read_bytes()).hexdigest()
    return found


def history_plan(reviewed, files, index, *, legacy=False):
    prefix, tag = ('legacy:', 'v0182') if legacy else ('', 'v021')
    if (not isinstance(reviewed, dict) or set(reviewed) != {'versions', 'regressions', 'sources_sha256'}
            or reviewed['versions'] != [VERSION, LEGACY_VERSION] or not reviewed['regressions']):
        raise ValueError('missing regression profile')
    result, expected, ids = [], set(), set()
    for name, domain, command, *steps in reviewed['regressions']:
        source = 'bug-' + name + '.md'
        match = re.fullmatch(r'(bug-[0-9]{8}-[a-f0-9]{6})(?:-[a-z-]+)?[.]md', source)
        if not match or source in expected or match[1] in ids:
            raise ValueError('invalid or duplicate regression identifier: ' + source)
        expected.add(source)
        ids.add(match[1])
        anchor = prefix + 'cli:' + command
        if (anchor not in index or index[anchor]['domain'] != domain or not steps
                or not domain or not command
                or len(steps) != len(set(steps)) or any(not re.fullmatch('[a-z0-9-]+', s) for s in steps)):
            raise ValueError('unowned historical outcome or duplicate scenario: ' + source)
        pending = {'replay:' + s: f'rp13b.{domain}.history.{match[1]}.{s}.{tag}.r1' for s in steps}
        result.append(dict(behavior_id=prefix + 'history:' + match[1], domain=domain, cases=[],
                           source=source, anchor=anchor, unimplemented=list(pending), pending_case_ids=pending))
    if expected != files.keys():
        raise ValueError(f'historical PRD drift: new={sorted(files.keys() - expected)}, '
                         f'missing={sorted(expected - files.keys())}')
    pins = reviewed['sources_sha256']
    if not isinstance(pins, dict) or pins.keys() != expected:
        raise ValueError('missing or stale historical source pins')
    changed = sorted(name for name in expected if pins[name] != files[name])
    if changed:
        raise ValueError(f'review changed historical PRDs against catalog/history.json: {changed}')
    return result


def attach_history(plan, *, legacy=False):
    index = {item['behavior_id']: item for item in plan}
    spec = json.loads((CATALOG / 'history.json').read_bytes())
    history = history_plan(spec, sources(), index, legacy=legacy)
    if any(i['behavior_id'] in index for i in history):
        raise ValueError('duplicate historical behavior')
    by_id = {item['behavior_id']: item for item in history}
    ids = {c['case_id'] for item in plan for c in item['cases']}
    for item in history:
        for pending in item['pending_case_ids'].values():
            if pending in ids:
                raise ValueError('duplicate pending historical case: ' + pending)
            ids.add(pending)
    for case in prompt_file.cases(legacy):
        item = by_id.get(case['behavior_id'])
        if (not item or item['domain'] != case['domain'] or item['anchor'] != case['related'][0]
                or case['case_id'] in ids or any(index.get(link, {}).get('domain') != case['domain']
                                                for link in case['related'])):
            raise ValueError('duplicate or misassociated prompt file case: ' + case['case_id'])
        ids.add(case['case_id'])
        item['cases'].append(case)
    for case in restart_inspect.cases(legacy):
        item = by_id.get(case['behavior_id'])
        prefix = 'legacy:' if legacy else ''
        cli = prefix + 'cli:' + '.'.join(case['args'][2:-2])
        if (not item or item['domain'] != case['domain'] or item['anchor'] != prefix + 'cli:inspect'
                or case['related'][0] != cli or case['case_id'] in ids
                or any(index.get(link, by_id.get(link, {})).get('domain') != case['domain']
                       for link in case['related'])):
            raise ValueError('duplicate or misassociated restart inspection: ' + case['case_id'])
        ids.add(case['case_id'])
        item['cases'].append(case)
    plan.extend(history)
