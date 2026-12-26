"""Closed agents before and after a real daemon restart. No session is resumed."""
import json

from cli_config import encode, fingerprint
from stored_agents import RECORDS, full_id, stamp

BUG = 'history:bug-20261216-65d8b1'
RECOVERY = 'history:bug-20261216-047d08'
JOURNEY = 'restart-inspect'
DRIVER = 'cli-inspect'
MISSING = full_id('9000009')
# Explicit expectations for both boots. Step one after restart must never poll.
STEPS = (
    (1, 'closed', 'inspect', full_id('a000001'), 'a000001'),
    (1, 'archived', 'agent.inspect', full_id('e000005'), 'e000005'),
    (1, 'prefix', 'inspect', 'c000003', 'c000003'),
    (1, 'absent', 'inspect', MISSING, None),
    (1, 'internal', 'agent.inspect', full_id('f000006'), None),
    (1, 'retry', 'agent.inspect', full_id('a000001'), 'a000001'),
    (2, 'first', 'inspect', full_id('a000001'), 'a000001'),
    (2, 'archived-prefix', 'agent.inspect', 'e000005', 'e000005'),
    (2, 'title', 'inspect', 'fixture-b000002', 'b000002'),
    (2, 'spaces', 'agent.inspect', '  c000003  ', 'c000003'),
    (2, 'background', 'inspect', full_id('d000004'), 'd000004'),
    (2, 'blank', 'inspect', '   ', None),
    (2, 'still-absent', 'agent.inspect', MISSING, None),
    (2, 'still-internal', 'inspect', 'f000006', None),
    (2, 'recover', 'inspect', full_id('a000001'), 'a000001'),
)


def cases(legacy):
    prefix, tag = ('legacy:', 'v0182') if legacy else ('', 'v021')
    for step, (boot, name, cmd, identifier, short) in enumerate(STEPS, 1):
        links = ['cli:' + cmd, RECOVERY]
        if identifier.strip():
            links.extend(['api:client:DaemonClientCore.fetchAgent', 'ws:session.in:fetch_agent_request',
                          'ws:session.out:fetch_agent_response'])
        yield dict(case_id=f'rp13b.agents.cli.inspect.restart-{name}.{tag}.r1', domain='agents',
                   behavior_id=prefix + BUG, related=[prefix + link for link in links],
                   scenario='restart-' + name, journey=JOURNEY, step=step, boot=boot,
                   driver=DRIVER, args=['--home', '../.paseo', *cmd.split('.'), identifier, '--json'],
                   assertion=DRIVER if short else 'rejection', expect=short,
                   client='create' if step == 1 else 'reuse')


def first(case):
    return case['step'] == 1 or STEPS[case['step'] - 2][0] != case['boot']


def last(case):
    return case['step'] == len(STEPS) or STEPS[case['step']][0] != case['boot']


def streams(case):
    short = case['expect']
    if not short:
        identifier = case['args'][-2]
        if identifier.strip():
            error = dict(code='AGENT_NOT_FOUND', message='Agent not found: ' + identifier,
                         details='Use "paseo ls" to list available agents')
        else:
            error = dict(code='MISSING_AGENT_ID', message='Agent ID is required',
                         details='Usage: paseo agent inspect <id>')
        return 1, b'', encode({'error': error})
    day, thinking, _ = RECORDS[short]
    archived = short == 'e000005'
    # CLI inspect serializer and server/agent/agent-projections.js. Preserve key order.
    data = dict(Id=full_id(short), Name='fixture-' + short, Provider='codex', Model='-',
                Thinking=thinking, Status='closed', Archived=archived, ArchivedAt=stamp(18) if archived else None,
                Mode='default', Cwd='$work', CreatedAt=stamp(day), UpdatedAt=stamp(16 - day), LastUsage=None,
                Capabilities=dict(Streaming=False, Persistence=True, DynamicModes=False, McpServers=False),
                AvailableModes=[], PendingPermissions=[], Worktree=None, ParentAgentId=None)
    return 0, encode(data), b''


def normalize(stdout, cwd):
    # The temporary directory is ASCII. Don't reserialize JSON or accept literal placeholders.
    marker = b'"Cwd": ' + json.dumps(str(cwd)).encode()
    if stdout.count(marker) == 1:
        return stdout.replace(marker, b'"Cwd": "$work"'), True
    return stdout, False


def mismatches(case, stdout):
    # Only report names declared by this profile. Do not expose unknown keys or values.
    expected = streams(case)[1]
    if stdout == expected:
        return []
    if not expected:
        return ['unexpected-output']
    if not stdout:
        return ['missing-output']
    want = json.loads(expected)
    try:
        data = json.loads(stdout)
    except (ValueError, UnicodeError):
        return ['invalid-document']
    if not isinstance(data, dict):
        return ['invalid-document']
    fields = [key for key, value in want.items() if key not in data or encode(value) != encode(data[key])]
    if data.keys() - want.keys():
        fields.append('extra-fields')
    return fields or ['format-or-order']


def check_projection(case, obs):
    fields = obs.get('inspect_mismatches')
    digest = obs['stdout_sha256']
    expected = streams(case)[1]
    if digest == fingerprint(expected):
        valid = fields == []
    elif not expected:
        valid = fields == ['unexpected-output']
    elif digest == fingerprint(b''):
        valid = fields == ['missing-output']
    else:
        keys = [*json.loads(expected), 'extra-fields']
        valid = fields in (['invalid-document'], ['format-or-order']) or (
            isinstance(fields, list) and fields and fields == [key for key in keys if key in fields])
    if not valid or (obs.get('cwd_substituted') and digest == fingerprint(b'')):
        raise ValueError('inconsistent inspect output diagnostic')


def check_batch(batch, legacy):
    if json.dumps(batch, sort_keys=True) != json.dumps(list(cases(legacy)), sort_keys=True):
        raise ValueError('unreviewed restart-inspect command, order or boot')


def check_history(batch, results, legacy):
    group = [c for c in batch if c.get('driver') == DRIVER]
    if not group:
        return
    check_batch(group, legacy)
    rows = [r for r in results if r['driver'] == DRIVER]
    for peer in ('node', 'rust'):
        previous = 'absent'
        for row in rows:
            obs = row[peer]
            if obs['client_before'] != previous:
                raise ValueError('discontinuous restart-inspect client: ' + row['case_id'])
            previous = obs['client_after']
