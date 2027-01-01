"""Rust CLI presentation actions. The private peer cannot run any operation it receives."""
import json

from extension_lists import FLAGS, STEPS, check_rendering, host_directory, host_summary, render, stop_error, yaml
from extensions import digest, sha

AGENT = 'abcdeff0-0000-4000-8000-000000000001'
DATE = '2025-03-02T07:06:05.000Z'
TARGET = 'unix:./offline.sock'
HOST = dict(registrationId='h1', label='本机', serverId='srv_a', enabled=False, status='disabled',
            metadata={'keep': '1', 'remove': 'x'})
PROJECT = dict(projectId='p-one', projectDisplayName='甲', projectRootPath='/fixture', projectKind='non_git')
SNAPSHOT = dict(id=AGENT, provider='pi', status='idle', cwd='/fixture', title='甲', createdAt=DATE, updatedAt=DATE)


def host_contracts():
    add = dict(connection=TARGET, label='本机', metadata={'keep': '1', 'remove': 'x'})
    yield 'host.add', [TARGET, '--label', '本机', '--meta', 'keep=1', '--meta', 'remove=x'], [
        (dict(type='hosts.add.request', input=add), ('hosts.add.response', dict(host=host_summary(HOST))))], host_summary(HOST), 'h1'
    for op in ('inspect', 'disable', 'enable', 'update', 'rm'):
        old = dict(HOST, enabled=True, status='offline') if op == 'disable' else HOST
        directory = host_directory([dict(HOST, registrationId='h2'), old])
        calls = [(dict(type='hosts.list.request'), ('hosts.list.response', dict(directory=directory)))]
        args = ['h1']
        row = old
        if op == 'rm':
            calls.append((dict(type='hosts.remove.request', registrationId='h1'),
                          ('hosts.remove.response', dict(registrationId='h1'))))
        elif op != 'inspect':
            if op == 'update':
                args += ['--label', '', '--meta', 'team=a=b', '--remove-meta', 'remove']
                patch = dict(label=None, metadata={'keep': '1', 'team': 'a=b'})
                row = dict(HOST, **patch)
            else:
                patch = dict(enabled=op == 'enable')
                row = dict(HOST, enabled=patch['enabled'], status='offline' if patch['enabled'] else 'disabled')
            calls.append((dict(type='hosts.update.request', registrationId='h1', patch=patch),
                          ('hosts.update.response', dict(host=host_summary(row)))))
        yield 'host.' + op, args, calls, host_summary(row), 'h1'


def project_contracts():
    query = dict(type='project.list.request')
    yield 'project.create', ['.'], [
        (query, ('project.list.response', dict(projects=[]))),
        (dict(type='project.add.request', cwd='.'), ('project.add.response', dict(project=PROJECT)))
    ], dict(projectId='p-one', name='甲', kind='non_git', path='/fixture'), 'p-one'
    yield 'project.rename', ['p-one', '  乙  '], [
        (dict(type='project.rename.request', projectId='p-one', customName='乙'),
         ('project.rename.response', dict(projectId='p-one', accepted=True, customName='乙', error=None)))
    ], dict(projectId='p-one', name='乙'), 'p-one'
    yield 'project.delete', ['p-o'], [
        (query, ('project.list.response', dict(projects=[dict(PROJECT, projectId='p-two'), PROJECT]))),
        (dict(type='project.remove.request', projectId='p-one'),
         ('project.remove.response', dict(removedWorkspaceIds=['w2', 'w1'])))
    ], dict(projectId='p-one', removedWorkspaceIds=['w2', 'w1']), 'p-one'
    yield 'workspace.archive', ['w-o'], [
        (dict(type='fetch_workspaces_request', page=dict(limit=200), filter=dict(includeBackground=True, idPrefix='w-o')),
         ('fetch_workspaces_response', dict(entries=[dict(id='w-one')], pageInfo=dict(hasMore=False, nextCursor=None)))),
        (dict(type='archive_workspace_request', workspaceId='w-one'),
         ('archive_workspace_response', dict(archivedAt=DATE)))
    ], dict(workspaceId='w-one', status='archived', archivedAt=DATE), 'w-one'


def agent_contracts():
    read = (dict(type='fetch_agent_request', agentId='abcdeff'), ('fetch_agent_response', dict(agent=SNAPSHOT)))
    yield 'agent.inspect', ['abcdeff'], [read], dict(
        Id=AGENT, Name='甲', Provider='pi', Model='-', Thinking='auto', Status='idle', Archived=False,
        ArchivedAt=None, Mode='default', Cwd='/fixture', CreatedAt=DATE, UpdatedAt=DATE, LastUsage=None,
        Capabilities=None, AvailableModes=None, PendingPermissions=[], Worktree=None, ParentAgentId=None), AGENT
    yield 'agent.import', ['session-offline', '--provider', 'pi', '--label', 'key=甲'], [
        (dict(type='import_agent_request', sessionId='session-offline', provider='pi', cwd='$cwd', labels={'key': '甲'}),
         ('import_agent_response', dict(agent=SNAPSHOT)))
    ], dict(agentId=AGENT, status='created', provider='pi', cwd='/fixture', title='甲'), AGENT
    yield 'agent.stop', ['abcdeff'], [read, (
        dict(type='cancel_agent_request', agentId=AGENT), ('cancel_agent_response', dict(agentId=AGENT)))
    ], dict(stoppedCount=1, agentIds=[AGENT]), AGENT
    yield 'agent.archive', ['abcdeff'], [read, (
        dict(type='archive_agent_request', agentId=AGENT), ('archive_agent_response', dict(archivedAt=DATE)))
    ], dict(agentId=AGENT, status='archived', archivedAt=DATE), AGENT
    yield 'agent.send', ['abcdeff', '--prompt', '甲', '--behavior', 'queue', '--no-wait'], [read, (
        dict(type='send_agent_message_request', agentId=AGENT, text='甲', messageId='$uuid', activeTurnBehavior='queue'),
        ('send_agent_message_response', dict(deliveryStatus='queued', activeTurnBehavior='queue', guidance='Later')))
    ], dict(agentId='abcdeff', status='queued', message='Later', activeTurnBehavior='queue'), 'abcdeff'
    item = dict(type='user_message', text='  甲  ')
    yield 'agent.logs', ['abcdeff', '--tail', '1'], [read, (
        dict(type='fetch_agent_timeline_request', agentId=AGENT, direction='tail', limit=1, projection='projected'),
        ('fetch_agent_timeline_response', dict(epoch='one', hasOlder=False, startCursor=dict(epoch='one', seq=1),
                                               entries=[dict(seqStart=1, timestamp=DATE, item=item)])))
    ], dict(agentId=AGENT, items=[item]), ''

    workspace = dict(id='w-one', workspaceDirectory='/fixture')
    directory = dict(entries=[dict(id='w-two', workspaceDirectory='/other'), workspace],
                     pageInfo=dict(hasMore=False, nextCursor=None))
    args = ['  甲  ', '--provider', 'pi', '--workspace', 'w-o', '--name', '甲', '--label', 'key=a=b', '--no-wait']
    create = dict(type='agent.create.request', config=dict(provider='pi', cwd='/fixture', title='甲'),
                  workspaceId='w-one', initialPrompt='  甲  ', labels={'key': 'a=b'})
    yield 'agent.run', args, [
        (dict(type='fetch_workspaces_request', filter=dict(includeBackground=True), page=dict(limit=200)),
         ('fetch_workspaces_response', directory)),
        (create, ('agent.create.response', dict(agent=dict(SNAPSHOT, status='running'))))
    ], dict(agentId=AGENT, status='running', provider='pi', cwd='/fixture', title='甲'), AGENT


CONTRACTS = [*host_contracts(), *project_contracts(), *agent_contracts()]
COVERED = {f'{path}:{flag}' for path, *_ in CONTRACTS for flag in FLAGS} | {'agent.logs:--json'}
COUNT = len(CONTRACTS) * len(STEPS)


def scalar(value):
    return json.dumps(value, ensure_ascii=False, separators=(',', ':'))


def display(path, row, quiet_id, fmt, scenario):
    if fmt == 'json':
        return json.dumps(row, ensure_ascii=False, indent=2)
    if fmt == 'yaml':
        return '\n'.join(yaml(row))
    if path == 'agent.logs':
        # The table path prints activity lines directly, even in quiet mode.
        return '' if scenario == 'short-quiet' else '[User] 甲'
    if fmt == 'ids':
        return quiet_id
    if path == 'project.rename':
        body = row['projectId'] + '       ' + row['name'] if fmt == 'table' else row['projectId'] + '  ' + row['name']
        return 'PROJECT ID  NAME\n' + body if fmt == 'table' else body
    if path == 'project.create':
        return render('project', [row], fmt)
    if path == 'agent.run':
        body = AGENT + '  running  pi        /fixture  甲'
        header = 'AGENT ID'.ljust(len(AGENT)) + '  STATUS   PROVIDER  CWD       TITLE'
        return header + '\n' + body if fmt == 'table' else AGENT + '  running  pi  /fixture  甲'
    if path == 'agent.send':
        return ('AGENT ID  STATUS  MESSAGE' + '\n' + 'abcdeff   queued  Later'
                if fmt == 'table' else 'abcdeff  queued  Later')
    return '\n'.join(k + ': ' + (v if isinstance(v, str) else scalar(v)) for k, v in row.items())


def cases():
    for path, args, calls, row, quiet_id in CONTRACTS:
        for step, (scenario, flags, fmt) in enumerate(STEPS, 1):
            trace = calls
            if fmt == 'error':
                request = calls[-1][0]
                refused = dict(requestType=request['type'], code='action_refused', error='Fixture refused')
                trace = [*calls[:-1], (request, ('rpc_error', refused))]
                err = json.dumps(dict(error=dict(code='action_refused', message='Fixture refused')), indent=2)
                message = stop_error(AGENT, '$PID') if path == 'agent.stop' else (err + '\n').encode()
                outputs = (1, sha(b''), sha(message))
            else:
                out = display(path, row, quiet_id, fmt, scenario)
                outputs = (0, sha((out + '\n').encode() if out else b''), sha(b''))
            meta = dict(domain='extensions', behavior_id='rust:cli:' + path, journey='action-' + path,
                        case_id=f'rp13b.extensions.cli.{path}.action-{scenario}.r1', step=step,
                        scenario=scenario, args=[*path.split('.'), *args, *flags], tty=scenario == 'no-color',
                        kind='rejection' if fmt == 'error' else 'positive')
            meta['case_sha256'] = digest([meta, trace, outputs])
            yield meta, trace, outputs


def check(rows):
    check_rendering(rows, cases())
