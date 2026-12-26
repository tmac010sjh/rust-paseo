"""Two separately reviewed host command profiles, one disabled directory entry."""
import json
import re

from cli_config import encode, fingerprint
from oracle import CATALOG, LEGACY_VERSION, VERSION

JOURNEY = 'cli-host'
ERRORS = ('invalid_metadata', 'host_unknown')
UNUSED = 'unix:./unused.sock'


def hosts(state):
    if state == 'empty':
        return []
    label, metadata = {
        'initial': ('Desk', {'keep': 'yes', 'remove': 'old'}),
        'edited': ('家 二', {'keep': 'yes', 'team': 'x=y'}),
        'cleared': (None, {'keep': 'yes'}),
    }[state]
    return [dict(registrationId='hst_fixture', serverId='srv_fixture', label=label,
                 source={'id': 'local', 'key': 'desk'}, metadata=metadata, enabled=False,
                 status='disabled', targetDescription='local fixture', lastOnlineAt=None,
                 nextRetryAt=None, error=None)]


def contents(state):
    rows = [dict(host, connection=UNUSED) for host in hosts(state)]
    return json.dumps(rows, ensure_ascii=False, separators=(',', ':')).encode()


def cases(legacy, home):
    prefix, tag = ('legacy:', 'v0182') if legacy else ('', 'v021')
    path = CATALOG / ('legacy/cli-host.json' if legacy else 'cli-host.json')
    profile = json.loads(path.read_bytes())
    if profile['upstream_version'] != (LEGACY_VERSION if legacy else VERSION):
        raise ValueError('wrong host CLI profile')
    state = 'initial'
    for n, (name, cmd, args, expect) in enumerate(profile['steps'], 1):
        if (cmd not in ('ls', 'inspect', 'disable', 'enable', 'update', 'rm', 'add')
                or cmd == 'enable' and args != ['hst_missing']
                or cmd == 'add' and args != [UNUSED, '--meta', 'broken']
                or any(a.startswith('-') and a not in ('--label', '--meta', '--remove-meta') for a in args)):
            raise ValueError('unreviewed CLI host operation')
        negative = expect in ERRORS
        write = cmd in ('disable', 'update', 'rm') and not negative
        after = expect if not negative else state
        if not write and state != after:
            raise ValueError('read changed the host directory')
        operations = [] if cmd == 'add' else [('listHosts', 'list')]
        if write:
            operations.append(('removeHost', 'remove') if cmd == 'rm' else ('updateHost', 'update'))
        links = [prefix + link for method, op in operations for link in (
            'api:client:DaemonClientCore.' + method, f'ws:session.in:hosts.{op}.request',
            f'ws:session.out:hosts.{op}.response')]
        yield dict(case_id=f'rp13b.transport.cli.host.{cmd}.{name}.{tag}.r1', domain='transport',
                   behavior_id=prefix + 'cli:host.' + cmd, driver='cli-list', scenario='host-' + name,
                   args=['--home', home, 'host', cmd, *args, '--json'], journey=JOURNEY, step=n, boot=1,
                   related=links, client='create' if n == 1 else 'reuse', before=state, after=after,
                   change='replaced' if write else 'same', expect=expect,
                   assertion='rejection' if negative else 'cli-list')
        state = after


def streams(case):
    expect, cmd = case['expect'], case['args'][3]
    if expect in ERRORS:
        msg = ('Metadata must use key=value' if expect == 'invalid_metadata' else
               'Unknown registration ' + case['args'][4])
        return 1, b'', encode(dict(error=dict(code=expect, message=msg)))
    result = hosts(case['before'] if cmd == 'rm' else expect)
    return 0, encode(result if cmd == 'ls' else result[0]), b''


def expected(case):
    return dict(before_sha256=fingerprint(contents(case['before'])), disk_sha256=fingerprint(contents(case['after'])),
                before_mode=0o600, disk_mode=0o600, change=case['change'], no_staging=True,
                before_value=case['before'], disk_value=case['after'])


def value(file):
    # A diagnostic projection only. Raw bytes and permissions remain mandatory.
    if not file:
        return 'absent'
    try:
        data = json.dumps(json.loads(file.data), sort_keys=True)
    except (UnicodeError, ValueError):
        return 'other'
    return next((k for k in ('initial', 'edited', 'cleared', 'empty')
                 if data == json.dumps(json.loads(contents(k)), sort_keys=True)), 'other')


def observe(first, last, transition, home):
    return dict(before_sha256=fingerprint(first.data) if first else None,
                disk_sha256=fingerprint(last.data) if last else None,
                before_mode=first.mode if first else None, disk_mode=last.mode if last else None,
                before_value=value(first), disk_value=value(last),
                change=transition(first, last), no_staging=not any(home.glob('.hosts-*.tmp')))


def check(row):
    for stem in ('before', 'disk'):
        checksum, mode = row[stem + '_sha256'], row[stem + '_mode']
        label = row[stem + '_value']
        if checksum is None and mode is None and label == 'absent':
            continue
        if (not isinstance(checksum, str) or not re.fullmatch('[a-f0-9]{64}', checksum)
                or type(mode) is not int or not 0 <= mode <= 0o7777
                or label not in ('initial', 'edited', 'cleared', 'empty', 'other')
                or any(checksum == fingerprint(contents(k)) and label != k
                       for k in ('initial', 'edited', 'cleared', 'empty'))):
            raise ValueError('invalid host file observation')
    change = row['change']
    first, last = state(row, 'before'), state(row, 'disk')
    if (type(row['no_staging']) is not bool or change not in ('same', 'created', 'removed', 'replaced', 'modified')
            or change == 'same' and first != last
            or change == 'created' and (first[0] is not None or last[0] is None)
            or change == 'removed' and (first[0] is None or last[0] is not None)
            or change in ('modified', 'replaced') and (first[0] is None or last[0] is None)):
        raise ValueError('invalid host directory change')


def state(row, stem):
    return row[stem + '_sha256'], row[stem + '_mode'], row[stem + '_value']
