"""Independently reconstruct the reviewed send evidence. Known differences still block."""
from . import evidence
from .profiles import LEGACY_VERSION, VERSION, catalog
from cli_config import encode, fingerprint
from prompt_file import greeting
import extension_actions

# Includes original IDs in order, argv, TTY, the public two-call fixture and output hashes.
PLAN = '9483c311e429ab746dfef71fa5282b6e036e0b9e151b06fc2dbda31628736d94'
SEND = 'send_agent_message_request'
SERVER = 'rp13l-server'
SHORT = 'abcdeff'


def cases():
    plan = [c for c in extension_actions.cases() if c[0]['behavior_id'] == 'rust:cli:agent.send']
    if catalog.digest(plan) != PLAN:
        raise ValueError('unreviewed agent.send rendering plan')
    return plan


def node_output(scenario):
    """Reproduce only these synthetic outputs using the Node column and serialization rules."""
    empty = fingerprint(b'')
    if scenario == 'refused':
        error = dict(name='DaemonRpcError', requestId='$request-1', requestType=SEND,
                     code='action_refused', serverId=SERVER, userMessage='Fixture refused',
                     message=f'Fixture refused requestType={SEND} code=action_refused')
        return (1, empty, fingerprint(encode(dict(error=error)))), 'error-fields-and-message'

    # Both versions insert activeTurnBehavior before message. Do not sort JSON keys.
    data = dict(agentId=SHORT, status='queued', activeTurnBehavior='queue', message='Later')
    if scenario in ('json', 'override', 'recovered'):
        out, change = encode(data), 'json-field-order'
    elif scenario == 'yaml':
        # YAML.stringify terminates the document, then the CLI adds its own newline.
        out = (''.join(f'{k}: {v}\n' for k, v in data.items()) + '\n').encode()
        change = 'yaml-field-order-quoting-and-newline'
    elif scenario in ('quiet', 'short-quiet'):
        out, change = b'abcdeff\n', None
    elif scenario in ('default', 'table', 'alias', 'no-headers', 'no-color'):
        def line(agent, status, message):
            return f'{agent:12}  {status:12}  {message:40}\n'
        header = '' if scenario == 'no-headers' else line('AGENT ID', 'STATUS', 'MESSAGE')
        out = (header + line(SHORT, 'queued', 'Later')).encode()
        change = 'table-padding'
    else:
        raise ValueError('unknown send scenario')
    return (0, fingerprint(out), empty), change


def trace(version, node, calls):
    hello = greeting(version) if node else dict(
        type='hello', clientType='cli', protocolVersion=1, clientId='rust-cli-$pid',
        capabilities=dict(selective_agent_timeline=True, owned_subscriptions=True,
                          agent_active_turn_behaviors=True))
    status = dict(status='server_info', protocolVersion=1, version=version, serverId=SERVER,
                  features=dict(nonAgentMessageQueue=True))
    frames = [hello, dict(type='status', payload=status)]
    (query, (response, snapshot)), (send, (kind, fields)) = calls
    if not node:
        frames.extend([dict(query, requestId='$lookup'),
                       dict(type=response, payload=dict(snapshot, requestId='$lookup'))])
    request = dict(send, requestId='$request-1', messageId='$message',
                   agentId=SHORT if node else extension_actions.AGENT)
    receipt = dict(fields, requestId='$request-1')
    if kind == 'send_agent_message_response':
        receipt.update(accepted=True, agentId=extension_actions.AGENT, messageId='$message')
    frames.extend([request, dict(type=kind, payload=receipt)])
    result = [dict(type=f['type'], sha256=catalog.digest(f)) for f in frames]
    result[-2]['target'] = 'short' if node else 'full'
    return result


def expected_rows(version):
    if version not in (VERSION, LEGACY_VERSION):
        raise ValueError('unknown send rendering profile')
    config = dict(version=1, daemon=dict(listen='$listen', relay=dict(enabled=False), mcp=dict(enabled=False)))
    disk = dict(sha256=fingerprint(encode(config)), hostnames='$absent')
    rows = []
    for meta, calls, public in cases():
        node_output_bytes, change = node_output(meta['scenario'])
        row = dict(case_id=meta['case_id'], case_sha256=meta['case_sha256'], scenario=meta['scenario'],
                   output_difference=change)
        for side, streams in [('node', node_output_bytes), ('rust', public)]:
            node = side == 'node'
            code, out, err = streams
            row[side] = dict(exit=code, stdout=out, stderr=err, trace=trace(version, node, calls),
                             client_before='absent', client_after='private' if node else 'absent',
                             client_change='created' if node else 'same', config_change='same',
                             config_before=disk, config_after=disk, output_matches_public=streams == public)
        row['differences'] = evidence.delta(row['node'], row['rust'])
        rows.append(row)
    return rows


def blocked(version, rows):
    expected = expected_rows(version)
    if not isinstance(rows, list) or len(rows) != len(expected):
        raise ValueError('incomplete send rendering evidence')
    for observed, reference in zip(rows, expected, strict=True):
        if catalog.digest(observed) != catalog.digest(reference):
            raise ValueError('unreviewed send rendering: ' + reference['case_id'])
    return any(row['differences'] for row in rows)
