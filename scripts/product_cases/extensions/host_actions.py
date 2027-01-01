"""Compare host add and ls capability checks, directory handling and presentation."""
from . import action_peer as peer, evidence, host_peer
from .profiles import VERSION, catalog
from prompt_file import check_version


# Complete first frames after binding the PID, client ID file and hostname.
# The Rust CLI sends the same three capabilities before learning the manager version.
RUST_HELLO = '3eaf1b3de2a4bd3312c756c55f81c22a47c7cd7aa902e5b720919f3a41a60776'
NODE_HELLO = {
    '0.21.0': '5afebbc04e511723e4d3c903212d61ad614ffbcb3a98e31cf2d837bf7f03e309',
    '0.18.2': '9b713c5c1debb0c2a61254a681a29069c6f550540d8fa2db72d92a857b9efc3c',
}

# Keep the reviewed spellings independent of the peer's argument list.
TABLE_FLAGS = {'default': [], 'format-cli': ['--format=cli'], 'format-table': ['--format=table']}


# Reconstruct the exact status fields for each refusal before the first RPC.
HANDSHAKE_REFUSALS = {
    'missing': dict(serverId='rp13l-server', features={}),
    'disabled': dict(serverId='rp13l-server', features=dict(connectedHosts=False)),
    'hello-public': {},
    'hello-capability': dict(features=dict(connectedHosts=True)),
    'hello-manager': dict(serverId='rp13l-server'),
    'hello-number': dict(serverId='rp13l-server', features=dict(connectedHosts=1)),
}


# Rust validates ownership before decoding rows, then checks for repeated IDs.
# These are local errors after a successful list RPC, never peer refusals.
OWNER_ERROR = ('server_id_mismatch', 'Host directory does not belong to the managing daemon')
LIST_ERROR = ('PROTOCOL_ERROR', 'Invalid hosts directory')
SHAPE_ERROR = ('PROTOCOL_ERROR', 'Invalid host registration')
IDENTITY_ERROR = ('PROTOCOL_ERROR', 'Missing host registration identity')
DIRECTORY_ERRORS = {
    'dir-public': OWNER_ERROR, 'dir-public-owned': SHAPE_ERROR, 'dir-no-owner': OWNER_ERROR,
    'dir-no-hosts': LIST_ERROR, 'dir-null-hosts': LIST_ERROR,
    'dir-other-owner': OWNER_ERROR, 'dir-duplicate': ('PROTOCOL_ERROR', 'Duplicate host registration'),
    'dir-blank-id': IDENTITY_ERROR, 'dir-blank-source': IDENTITY_ERROR,
    'dir-blank-key': IDENTITY_ERROR, 'dir-no-source': SHAPE_ERROR,
    'fields-null-permissions': SHAPE_ERROR, 'fields-unknown-permission': SHAPE_ERROR,
}


def case_ids(version):
    return [case['case_id'] for case in cases(version)]


def cases(version):
    if any(host_peer.LIST_ARGS.get(step) != flags for step, flags in TABLE_FLAGS.items()):
        raise ValueError('changed host list table arguments')
    args = ['--home', './home', 'host', 'add', 'unix:./offline.sock', '--label', '本机',
            '--meta', 'keep=1', '--meta', 'remove=x', '--json']
    add = [dict(case_id=evidence.case_id(version, 'host.add.' + step), path='host.add', step=step, args=args)
           for step in host_peer.STEPS]
    listing = [dict(case_id=evidence.case_id(version, 'host.ls.' + step), path='host.ls', step=step,
                    args=['--home', './home', 'host', 'ls', *flags])
               for step, flags in host_peer.LIST_ARGS.items()]
    return add + listing


def execute(version, profile, cli):
    node, base = profile['oracle']
    check_version(base, version != VERSION)
    plan = cases(version)
    rows = []
    # Listing starts in its own home. The add receipt never seeds a real directory.
    for path in ('host.add', 'host.ls'):
        steps = [case for case in plan if case['path'] == path]
        left = peer.execute([node, base / 'cli/bin/paseo'], version, 'node', steps)
        right = peer.execute([cli], version, 'rust', steps)
        rows.extend(dict(case, node=a, rust=b, differences=evidence.delta(a, b))
                    for case, a, b in zip(steps, left, right, strict=True))
    blocked(version, rows)
    return rows


def registration(rid, server, label, metadata):
    # Rebuild the full summary independently of the peer and its public fixture.
    return dict(registrationId=rid, serverId=server, label=label, source=dict(id='local', key=rid),
                metadata=metadata, enabled=False, status='disabled', targetDescription='local fixture',
                lastOnlineAt=None, nextRetryAt=None, error=None)


def added_host():
    return registration('h1', 'srv_a', '本机', {'keep': '1', 'remove': 'x'})


def list_hosts(step):
    hosts = [registration('h1', 'srv_a', '甲', {}), registration('h2', 'srv_b', 'Beta', {})]
    online = '2026-01-02T03:04:05.000Z'
    live = dict(version='0.21.0', permissions=['workspace.read', 'daemon.read'], connectedAt=online)
    optional = {
        'fields-absent': {},
        'fields-empty': dict(version=None, permissions=[], connectedAt=None),
        'fields-null-permissions': dict(live, permissions=None),
        'fields-unknown-permission': dict(live, permissions=['workspace.read', 'fixture.unknown', 'daemon.read']),
        'fields-live': live,
    }
    if step in optional:
        hosts[0].update(enabled=True, status='online', lastOnlineAt=online, **optional[step])
    elif step in ('dir-public', 'dir-public-owned'):
        keys = ('registrationId', 'label', 'serverId', 'enabled', 'status')
        return [{key: host[key] for key in keys} for host in hosts]
    elif step == 'dir-null-hosts':
        return None
    elif step == 'dir-empty':
        return []
    elif step == 'dir-reversed':
        return hosts[::-1]
    elif step == 'dir-future-field':
        hosts[0]['future_extension'] = {'preserved': True}
    elif step == 'dir-no-source':
        del hosts[1]['source']
    elif step.startswith('dir-'):
        second = {
            'dir-no-owner': {}, 'dir-other-owner': {}, 'dir-owner-retry': {}, 'dir-retry': {},
            'dir-same-server': dict(serverId='srv_a'),
            'dir-same-source': dict(source=dict(id='local', key='h1')),
            'dir-duplicate': dict(registrationId='h1'),
            'dir-blank-id': dict(registrationId=''),
            'dir-blank-source': dict(source=dict(id='', key='h2')),
            'dir-blank-key': dict(source=dict(id='local', key='')),
        }
        if step not in second:
            raise ValueError('unreviewed host directory step')
        hosts[1].update(second[step])
    return hosts


def list_output(step, node):
    # Node writes no bytes for an absent list, but renders an explicit null.
    if node and step == 'dir-no-hosts':
        return b''
    # Both receive the extra property. Rust prints the typed HostSummary,
    # while both Node CLIs print the original directory row.
    if step == 'dir-future-field' and not node:
        return peer.encode(list_hosts('json'))
    # Even the 0.18.2 CLI prints all three fields when supplied by the manager.
    json_steps = ('json', 'retry', 'fields-absent', 'fields-empty', 'fields-null-permissions',
                  'fields-unknown-permission', 'fields-live', 'hello-retry')
    if step in json_steps or step.startswith('dir-'):
        return peer.encode(list_hosts(step))
    if step == 'quiet':
        return b'h1\nh2\n'
    if step not in TABLE_FLAGS and step != 'no-headers':
        raise ValueError('unreviewed host list output')
    # Both CLIs size columns from the visible rows. Node also pads the final
    # SOURCE heading to the width of local/h1, including two trailing spaces.
    rows = [['ID', 'LABEL', 'SERVER', 'ENABLED', 'STATUS']] if step in TABLE_FLAGS else []
    for host in list_hosts(step):
        row = [host['registrationId'], host['label'], host['serverId'], 'false', host['status']]
        if node:
            row.append(host['source']['id'] + '/' + host['source']['key'])
        rows.append(row)
    if node and step in TABLE_FLAGS:
        rows[0].append('SOURCE')
    widths = [max(map(len, col)) for col in zip(*rows, strict=True)]
    if not node:
        widths[-1] = 0  # Rust leaves the last column unpadded.
    return ''.join('  '.join(value.ljust(width) for value, width in zip(row, widths, strict=True)) + '\n'
                   for row in rows).encode()


def host_trace(version, case, side):
    step = case['step']
    hello = dict(type='hello', sha256=NODE_HELLO[version] if side == 'node' else RUST_HELLO)
    enabled = dict(serverId='rp13l-server', features=dict(connectedHosts=True))
    info = dict(status='server_info', protocolVersion=1, version=version, **HANDSHAKE_REFUSALS.get(step, enabled))
    messages = [dict(type='status', payload=info)]
    if step not in HANDSHAKE_REFUSALS:
        if case['path'] == 'host.add':
            request = dict(type='hosts.add.request', requestId='$request-1',
                           input=dict(connection='unix:./offline.sock', label='本机',
                                      metadata={'keep': '1', 'remove': 'x'}))
        else:
            request = dict(type='hosts.list.request', requestId='$request-1')
        messages.append(request)
        if step == 'refused':
            payload = dict(requestId='$request-1', requestType=request['type'],
                           code='action_refused', error='Fixture refused')
            messages.append(dict(type='rpc_error', payload=payload))
        elif case['path'] == 'host.add':
            messages.append(dict(type='hosts.add.response', payload=dict(requestId='$request-1', host=added_host())))
        else:
            directory = {} if step == 'dir-no-hosts' else dict(hosts=list_hosts(step))
            if step not in ('dir-public', 'dir-no-owner'):
                owner = 'other-manager' if step == 'dir-other-owner' else 'rp13l-server'
                directory['self'] = dict(serverId=owner, label='manager')
            messages.append(dict(type='hosts.list.response', payload=dict(requestId='$request-1', directory=directory)))
    return [hello, *peer.trace(messages)]


def expected(version, case, side):
    node = side == 'node'
    listing = case['path'] == 'host.ls'
    step = case['step']
    first = step == 'missing'
    if not listing and (case['path'] != 'host.add' or step not in ('missing', 'disabled', 'first', 'refused', 'retry')):
        raise ValueError('unreviewed host action')
    denied = step in HANDSHAKE_REFUSALS
    invalid = listing and not node and step in DIRECTORY_ERRORS
    config = dict(sha256=peer.fingerprint(peer.encode(peer.initial('$listen'))), hostnames='$absent')
    out = err = b''
    if node and step in ('hello-public', 'hello-capability'):
        err = peer.encode(dict(error=dict(code='DAEMON_UNREACHABLE',
            message='Cannot connect to daemon at home $home: Connection timed out',
            details='Start with: paseo daemon start --home "$home"')))
    elif step == 'hello-capability':
        err = peer.encode(dict(error=dict(code='server_id_mismatch',
                                          message='Missing or invalid selected host identity')))
    elif denied:
        message = ('Update the managing daemon to use connected hosts' if node else
                   'CLI stopped before the host request. Update the managing daemon to use connected hosts (connectedHosts).')
        err = peer.encode(dict(error=dict(code='unsupported_capability', message=message)))
    elif step == 'refused':
        error = dict(code='action_refused', message='Fixture refused')
        if node:
            kind = 'hosts.list.request' if listing else 'hosts.add.request'
            error = dict(name='DaemonRpcError', requestId='$request-1', requestType=kind,
                         code='action_refused', serverId='rp13l-server', userMessage='Fixture refused',
                         message=f'Fixture refused requestType={kind} code=action_refused')
        err = peer.encode(dict(error=error))
    elif invalid:
        code, message = DIRECTORY_ERRORS[step]
        err = peer.encode(dict(error=dict(code=code, message=message)))
    else:
        out = list_output(step, node) if listing else peer.encode(added_host())
    trace = host_trace(version, case, side)
    return dict(exit=int(denied or step == 'refused' or invalid),
                stdout=peer.fingerprint(out), stderr=peer.fingerprint(err),
                trace=trace, config_before=config, config_after=config,
                config_change='same', client_before='private' if node and not first else 'absent',
                client_after='private' if node else 'absent', client_change='created' if node and first else 'same')


def blocked(version, rows):
    plan = cases(version)
    if not isinstance(rows, list) or len(rows) != len(plan):
        raise ValueError('missing host capability execution')
    mismatch = False
    for case, row in zip(plan, rows, strict=True):
        left, right = (expected(version, case, side) for side in ('node', 'rust'))
        delta = evidence.delta(left, right)
        if catalog.digest(row) != catalog.digest(dict(case, node=left, rust=right, differences=delta)):
            raise ValueError('unreviewed host action: ' + case['case_id'])
        mismatch |= bool(delta)
    return mismatch
