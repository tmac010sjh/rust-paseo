"""Two live SDK connections sharing a request ID across errors and rejoin."""
import json
import re

from oracle import CATALOG, LEGACY_VERSION, VERSION

JOURNEY = 'agent-connections'
PAIR = ('A1', 'B1')
REJOIN = ('A1', 'B2')
BATCHES = {'first': PAIR, 'swap': PAIR, 'retry': PAIR, 'survivor': ('A1',),
           'rejoin': REJOIN, 'recover': REJOIN}


def specs(base, legacy):
    source = CATALOG / ('legacy/agent-connections.json' if legacy else 'agent-connections.json')
    profile = json.loads(source.read_bytes())
    pages = {c['scenario']: c for c in base if c.get('journey') == 'agent-pages'}
    if (profile['upstream_version'] != (LEGACY_VERSION if legacy else VERSION)
            or profile['request_id'] != 'rp13b-agents-shared'
            or [label for label, _ in profile['batches']] != list(BATCHES)):
        raise ValueError('unreviewed connection profile')
    result = []
    for batch, peers in profile['batches']:
        if tuple(peers) != BATCHES[batch] or len(set(peers.values())) != len(peers):
            raise ValueError('wrong participants for ' + batch)
        for channel, operation in peers.items():
            if operation not in pages or pages[operation]['domain'] != 'agents':
                raise ValueError('unreviewed page in concurrent group')
            connection = dict(batch=batch, channel=channel, participants=list(peers),
                              request_id=profile['request_id'], operation=operation)
            scenario = f'connection-{batch}-{channel.lower()}'
            result.append(dict(pages[operation], connection=connection, scenario=scenario,
                               journey=JOURNEY, step=len(result) + 1))
    return result


def check(case, row):
    expected, data = case['connection'], row['connection']
    participants = expected['participants']
    if (not isinstance(data, dict) or data.keys() != {'channel', 'batch', 'open', 'sent',
            'first_reply_after', 'settled', 'batch_sha256'}
            or data['channel'] != expected['channel'] or data['batch'] != expected['batch']
            or data['open'] != participants or type(data['settled']) is not bool
            or type(data['first_reply_after']) is not int or data['first_reply_after'] < 0
            or not isinstance(data['sent'], list) or any(k not in participants for k in data['sent'])
            or data['first_reply_after'] > len(data['sent'])
            or data['sent'].count(data['channel']) != row['requests']
            or not isinstance(data['batch_sha256'], str) or not re.fullmatch('[0-9a-f]{64}', data['batch_sha256'])):
        raise ValueError('invalid SDK connection evidence')
    if (row['correlated'] and (not data['settled'] or data['sent'] != participants
                               or data['first_reply_after'] != len(participants))):
        raise ValueError('missing concurrent requests or late traffic')


def check_history(results, digest):
    ordered = sorted((r for r in results if r.get('journey') == JOURNEY), key=lambda r: r['step'])
    if not ordered:
        return
    if [r['step'] for r in ordered] != list(range(1, 1 + sum(map(len, BATCHES.values())))):
        raise ValueError('incomplete connection journey')
    for side in ('node', 'rust'):
        start = 0
        for batch, channels in BATCHES.items():
            members = ordered[start:start + len(channels)]
            start += len(channels)
            proof = [r[side]['connection'] for r in members]
            shared = {k: proof[0][k] for k in ('open', 'sent', 'first_reply_after', 'settled')}
            traces = [[r['case_id'], r[side]['trace_sha256']] for r in members]
            checksum = digest([batch, shared, traces])
            for channel, item in zip(channels, proof, strict=True):
                if item != dict(shared, batch=batch, channel=channel, batch_sha256=checksum):
                    raise ValueError('inconsistent connection batch: ' + batch)
