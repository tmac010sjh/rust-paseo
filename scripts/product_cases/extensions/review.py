"""Separate product decisions from executable checks and from discovery coverage."""
from collections import defaultdict
from .profiles import HERE, ROOT, VERSION, LEGACY_VERSION, catalog, read
from . import aliases
from extension_worker import worker_cases
from extension_restart import cases as restart_cases
from extensions import PROBES, identity

VERSIONS = (VERSION, LEGACY_VERSION)
LEGACY_ABSENT = {'cli:hub.run', 'cli:plugin.require', 'cli:plugin.unrequire',
                 'ws:plugin.set_required.request', 'ws:plugin.set_required.response'}


def old_ids():
    report = read(ROOT / 'scripts/parity/report.json')
    keys = [r['id'] for rows in report['categories'].values() for r in rows if r['status'] == 'oos']
    if len(keys) != len(set(keys)) or len(keys) != 137:
        raise ValueError('re-review RP-5L exclusions')
    return sorted(keys)


def index_plan(plan):
    index, linked, references = {}, defaultdict(list), defaultdict(list)
    for item in plan:
        name = item['behavior_id'].removeprefix('legacy:')
        if name.startswith('ws:'):
            name = 'ws:' + name.split(':', 2)[2]
        if name in index and name in ('ws:ping', 'ws:pong', 'ws:session'):
            continue  # Not an RP-5L exclusion. Never collapse layers in the wire inventory.
        if name in index:
            raise ValueError('ambiguous old name ' + name)
        index[name] = item
        for case in item['cases']:
            for owner in [item['behavior_id'], *case.get('related', ())]:
                linked[owner].append(case['case_id'])
        for case in item.get('reference_cases', ()):
            for owner in [item['behavior_id'], *case.get('related', ())]:
                references[owner].append(case['case_id'])
    return index, linked, references


def history(profile, version, rust):
    rows = read(HERE / 'exclusions.json')
    if list(rows) != old_ids():
        raise ValueError('changed or missing old exclusions')
    index, linked, references = index_plan(profile['plan'])
    result = []
    for old, (target, scope, question) in rows.items():
        item = index.get(old)
        if not item:
            if version != LEGACY_VERSION or old not in LEGACY_ABSENT:
                raise ValueError('missing upstream entry: ' + old)
        elif item['behavior_id'].removeprefix('legacy:') != target:
            raise ValueError('reassigned exclusion: ' + old)
        kind, name = target.split(':', 1)
        tag = old.split(':', 1)[1]
        if kind == 'ws':
            lead = 'emit' if name.startswith('session.out:') else 'route'
            handler = (lead, tag) in rust
        else:
            handler = None
        row = dict(old_id=old, upstream=target if item else None, review=scope, question=question,
                   owner=item['domain'] if item else 'extensions', decision='pending',
                   registration=(kind, name) in rust, literal_lead=handler,
                   case_ids=linked[item['behavior_id']] if item else [],
                   node_only_cases=references[item['behavior_id']] if item else [],
                   pending=list(item.get('pending_case_ids', {}).values()) if item else [])
        if item and not (row['case_ids'] or row['pending']):
            raise ValueError('orphaned RP-5L review')
        result.append(row)
    return result


# A valid test in another domain cannot back this candidate. Keep the specific
# compatibility path and independent check bound even before ledger freezing.
CONTRACT = {
    'doctor': ('daemon', 'root', 'rp13b.extensions.cli.doctor.offline.r1'),
    'daemon-serve': ('daemon', 'root', 'rp13b.extensions.cli.daemon-serve.worker-default-listen.r1'),
    'tui': ('extensions', 'root', 'rp13l.extensions.tui.replay.r1'),
    'mcp-listen': ('daemon', 'config', 'mcp.off'),
    'mcp-injection': ('agents', 'config', 'pending:provider-injection'),
    'mcp-tools': ('services', 'config', 'mcp.on'),
    'force': ('daemon', 'daemon.restart', 'rp13b.extensions.cli.daemon.restart.local-forced.r1'),
    'kill-timeout': ('daemon', 'daemon.restart', 'rp13b.extensions.cli.daemon.restart.local-overflow.r1'),
    'format-cli': ('extensions', 'root', 'rp13b.extensions.cli.root.format-alias-cli.r1'),
    'version-V': ('extensions', 'root', 'rp13b.extensions.cli.root.version-alias.r1'),
    'allowed-hosts': ('daemon', 'onboard', 'allowed-hosts'),
    'name': ('agents', 'run', 'name'),
    'background': ('agents', 'run', 'background'),
    'detach': ('agents', 'run', 'detach'),
    'antigravity': ('agents', 'providers', 'pending:antigravity-offline'),
}


# Each scope question has a specific Node source, Rust lead and observation.
# A plugin timeline entry does not establish plugin runtime support.
CUTS = {
    'speech': ('speech', 'bootstrap.js#createSpeechService({',
        'paseo-cli/src/onboard.rs#voiceMode'),
    'dictation': ('signals-services', 'session.js#dictation_stream_chunk',
        'paseo-cli/src/onboard.rs#dictation'),
    'browser-tools': ('browser-host', 'bootstrap.js#new BrowserToolsBroker',
        'paseo-protocol/src/generated.rs#browserTools'),
    'plugins': ('plugins', 'bootstrap.js#new PluginService',
        'paseo-daemon/src/dispatch.rs#agent.timeline.append.request'),
    'web-ui': ('pages', 'web-ui.js#createWebUiMiddleware',
        'paseo-daemon/src/transport_http.rs#/health'),
    'omp': ('providers', 'agent/provider-registry.js#new OmpAgentClient',
        'paseo-daemon/src/provider_catalog.rs#const PROVIDERS'),
    'opencode': ('providers', 'agent/provider-registry.js#new OpenCodeRuntimeClient',
        'paseo-daemon/src/provider_catalog.rs#const PROVIDERS'),
}


def scope_surfaces(node, rust):
    result = {}
    for key, prefix in [('speech','speech.'), ('dictation','dictation_stream_'),
                        ('browser-tools','browser.'), ('plugins','plugin.rpc.')]:
        names = sorted(name for kind, name in node.keys() | rust.keys()
                       if kind == 'ws' and name.partition(':')[2].startswith(prefix))
        if not names:
            raise ValueError('missing scope registration: ' + key)
        result[key] = [('ws', name) for name in names]
    for key in ('omp','opencode'):
        result[key] = [('provider',key)]
    result['web-ui'] = sorted(k for k in node.keys() | rust.keys() if k[0] == 'http')
    return {k: [dict(surface=key[0], name=key[1], node=key in node, rust=key in rust)
                for key in keys] for k, keys in result.items()}


def check_decisions(data):
    """The current reviewed policy grants no approvals, even for well-tested additions."""
    if set(data) != {'candidates', 'allow', 'cuts'} or data['allow'] != []:
        raise ValueError('no extension has an approved exception')
    if set(data['candidates']) != CONTRACT.keys() or set(data['cuts']) != CUTS.keys():
        raise ValueError('unknown or missing review item')
    regressions = {identity(p)['case_id'] for p in PROBES}
    regressions.update(r['case_id'] for r in worker_cases())
    regressions.update(r['case_id'] for r, _, _ in restart_cases())
    regressions.update(aliases.arguments())
    regressions.update({'rp13l.extensions.tui.replay.r1', 'mcp.off', 'mcp.on',
                        'pending:provider-injection', 'pending:antigravity-offline'})
    bound = set()
    for key, item in data['candidates'].items():
        fields = {'reason','owner','versions','switch','default','compatibility','regression','impact','decision'}
        if (item.keys() != fields or item['versions'] != list(VERSIONS) or item['decision'] != 'pending'
                or item['owner'] not in (*catalog.DOMAINS, 'extensions')
                or (item['owner'], item['compatibility'], item['regression']) != CONTRACT[key]
                or item['regression'] not in regressions or item['regression'] in bound
                or any(not isinstance(item[k], str) or not item[k].strip() or '*' in item[k]
                       for k in fields - {'versions'}) or item['compatibility'] == item['regression']):
            raise ValueError('incomplete extension review: ' + key)
        bound.add(item['regression'])
    for key, item in data['cuts'].items():
        if (set(item) != {'node','rust','decision','question','witness'} or item['decision'] != 'pending'
                or (item['witness'], item['node'], item['rust']) != CUTS[key]
                or not all(isinstance(v, str) and v.strip() for v in item.values())):
            raise ValueError('incomplete scope review: ' + key)


def decisions(profile):
    data = read(HERE / 'decisions.json')
    check_decisions(data)
    server = profile['runtime'] / 'server/dist/server/server'
    for item in data['cuts'].values():
        for key, base in [('node', server), ('rust', ROOT / 'crates')]:
            file, literal = item[key].split('#', 1)
            text = (base / file).read_text()
            if literal not in text:
                raise ValueError('missing scope source: ' + file)
            item[key + '_line'] = text[:text.index(literal)].count(chr(10)) + 1
    return data
