"""Reviewed manager identity and host payloads for the private receipt-only peer."""
from .profiles import VERSION, catalog

MANAGER = 'rp13l-server'
ADD = 'hosts.add.request'
LIST = 'hosts.list.request'
TARGET = 'unix:./offline.sock'
METADATA = {'keep': '1', 'remove': 'x'}
STEPS = ('missing', 'disabled', 'first', 'refused', 'retry')
DIRECTORY_STEPS = (
    'dir-public', 'dir-public-owned', 'dir-no-owner', 'dir-other-owner', 'dir-owner-retry',
    'dir-no-hosts', 'dir-null-hosts', 'dir-empty', 'dir-reversed',
    'dir-same-server', 'dir-same-source', 'dir-duplicate',
    'dir-blank-id', 'dir-blank-source', 'dir-blank-key', 'dir-no-source', 'dir-future-field', 'dir-retry',
)
HELLO_STEPS = ('hello-public', 'hello-capability', 'hello-manager', 'hello-number', 'hello-retry')
NO_MANAGER = ('hello-public', 'hello-capability')
LIST_NO_RPC = ('missing', 'disabled', *NO_MANAGER, 'hello-manager', 'hello-number')
FIELD_STEPS = ('fields-absent', 'fields-empty', 'fields-null-permissions', 'fields-unknown-permission', 'fields-live')
LIST_ARGS = {
    'missing': ['--json'], 'disabled': ['--json'], 'default': [],
    'format-cli': ['--format=cli'], 'format-table': ['--format=table'], 'no-headers': ['--no-headers'],
    'quiet': ['--quiet'], 'json': ['--json'], 'refused': ['--json'], 'retry': ['--json'],
    **{step: ['--json'] for step in (*FIELD_STEPS, *DIRECTORY_STEPS, *HELLO_STEPS)},
}


def status(version, step):
    if step not in STEPS and step not in LIST_ARGS:
        raise ValueError('unreviewed host step')
    info = dict(status='server_info', protocolVersion=1, version=version)
    if step not in NO_MANAGER:
        info['serverId'] = MANAGER
    if step not in ('hello-public', 'hello-manager'):
        flag = 1 if step == 'hello-number' else step != 'disabled'
        info['features'] = {} if step == 'missing' else dict(connectedHosts=flag)
    return info


def summary(row):
    # Preserve all public fixture values. The source key is stable across
    # updates, independent of the mutable label or destination server.
    fields = {'registrationId', 'serverId', 'label', 'enabled', 'status'}
    if row.keys() not in (fields, fields | {'metadata'}):
        raise ValueError('unexpected host summary fixture')
    return dict(registrationId=row['registrationId'], serverId=row['serverId'], label=row['label'],
                source=dict(id='local', key=row['registrationId']), metadata=row.get('metadata', {}),
                enabled=row['enabled'], status=row['status'], targetDescription='local fixture',
                lastOnlineAt=None, nextRetryAt=None, error=None)


def added():
    return summary(dict(registrationId='h1', serverId='srv_a', label='本机', metadata=METADATA,
                        enabled=False, status='disabled'))


def directory(hosts):
    return dict(self=dict(serverId=MANAGER, label='manager'), hosts=[summary(row) for row in hosts])


def list_directory(hosts, step):
    if step not in LIST_ARGS or step in LIST_NO_RPC or step == 'refused':
        raise ValueError('unexpected host list response')
    result = directory(hosts)
    if step in FIELD_STEPS:
        # Keep the second registration unchanged and vary only the optional
        # fields on the same online destination, even for the older client.
        first = result['hosts'][0]
        first.update(enabled=True, status='online', lastOnlineAt='2026-01-02T03:04:05.000Z')
        if step == 'fields-empty':
            first.update(version=None, permissions=[], connectedAt=None)
        elif step != 'fields-absent':
            permissions = {
                'fields-null-permissions': None,
                'fields-unknown-permission': ['workspace.read', 'fixture.unknown', 'daemon.read'],
                'fields-live': ['workspace.read', 'daemon.read'],
            }[step]
            first.update(version='0.21.0', permissions=permissions, connectedAt=first['lastOnlineAt'])
    elif step in ('dir-public', 'dir-public-owned'):
        # Keep the exact public row order and keys, without completing the summaries.
        result['hosts'] = hosts
        if step == 'dir-public':
            del result['self']
    elif step == 'dir-no-owner':
        del result['self']
    elif step == 'dir-other-owner':
        result['self']['serverId'] = 'other-manager'
    elif step == 'dir-no-hosts':
        del result['hosts']
    elif step == 'dir-null-hosts':
        result['hosts'] = None
    elif step == 'dir-empty':
        result['hosts'] = []
    elif step == 'dir-reversed':
        result['hosts'].reverse()
    elif step == 'dir-future-field':
        # The protocol's HostSummary unknown-object-property fixture.
        result['hosts'][0]['future_extension'] = dict(preserved=True)
    elif step in DIRECTORY_STEPS and step not in ('dir-owner-retry', 'dir-retry'):
        first, second = result['hosts']
        if step == 'dir-same-server':
            second['serverId'] = first['serverId']
        elif step == 'dir-same-source':
            second['source'] = first['source'].copy()
        elif step == 'dir-duplicate':
            second['registrationId'] = first['registrationId']
        elif step == 'dir-blank-id':
            second['registrationId'] = ''
        elif step == 'dir-blank-source':
            second['source']['id'] = ''
        elif step == 'dir-blank-key':
            second['source']['key'] = ''
        elif step == 'dir-no-source':
            del second['source']
        else:
            raise ValueError('unreviewed directory change')
    return result


def render_payload(kind, fields):
    """Extend only the reviewed public fixture shapes. Leave request IDs and refusals intact."""
    if kind == 'status':
        if catalog.digest(fields) != catalog.digest(dict(status='server_info', protocolVersion=1, version=VERSION)):
            raise ValueError('changed public host greeting')
        return status(VERSION, 'first')
    if kind == 'hosts.list.response' and fields.keys() == {'requestId', 'directory'}:
        if fields['directory'].keys() == {'hosts'}:
            return dict(fields, directory=directory(fields['directory']['hosts']))
    if kind in ('hosts.add.response', 'hosts.update.response') and fields.keys() == {'requestId', 'host'}:
        return dict(fields, host=summary(fields['host']))
    if kind in ('hosts.remove.response', 'rpc_error'):
        return fields
    raise ValueError('unreviewed host response')
