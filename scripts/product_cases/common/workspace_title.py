"""Non-Git workspace title contract, shared by two separately pinned SDK profiles."""
import hashlib
import json
import re

from oracle import CATALOG, LEGACY_VERSION, VERSION
from stored_agents import SERVER_ID, stamp

JOURNEY = 'workspace-title'
WORKSPACE = 'workspace-fixture'
PROJECT = 'project-fixture'
CWD = '$fixture/work'
CREATED = stamp(1)
INITIAL = stamp(20)


def workspace(title, updated, cwd=CWD):
    # Do not seed only a minimal record. The first registry write would then
    # materialize unrelated schema defaults and obscure title-only mutations.
    return dict(workspaceId=WORKSPACE, projectId=PROJECT, cwd=cwd, kind='directory',
                displayName='work', title=title, branch=None, worktreeRoot=None, baseBranch=None,
                isPaseoOwnedWorktree=False, mainRepoRoot=None, createdAt=CREATED, updatedAt=updated,
                archivedAt=None, autoArchivedChangeRequestUrl=None, pinnedAt=None, metadata={},
                background=False)


def seed(home):
    cwd = home.parent / 'work'
    cwd.mkdir(mode=0o700)
    projects = home / 'projects'
    projects.mkdir(mode=0o700)
    server = home / 'server-id'
    server.write_text(SERVER_ID + '\n')
    server.chmod(0o600)
    project = dict(projectId=PROJECT, rootPath=str(cwd), kind='non_git', displayName='work',
                   projectKey=f'host:{SERVER_ID}:{cwd}', customName=None, customIconRevision=None,
                   createdAt=CREATED, updatedAt=INITIAL, archivedAt=None)
    fingerprints = []
    for name, record in [('projects', project), ('workspaces', workspace(None, INITIAL, str(cwd)))]:
        path = projects / (name + '.json')
        data = json.dumps([record], ensure_ascii=False, indent=2).encode()
        path.write_bytes(data)
        path.chmod(0o600)
        s = path.stat()
        fingerprints.append(':'.join(map(str, [s.st_dev, s.st_ino, s.st_mode, s.st_mtime_ns,
                                               s.st_ctime_ns, hashlib.sha256(data).hexdigest()])))
    # Compare file identity across process boundaries without exposing it in a report.
    return hashlib.sha256('|'.join(fingerprints).encode()).hexdigest()


def directory_entry(source, title, updated, legacy):
    name = title or 'work'
    checkout = dict(cwd=CWD, isGit=False, currentBranch=None, remoteUrl=None, worktreeRoot=None,
                    isPaseoOwnedWorktree=False, mainRepoRoot=None)
    placement = dict(projectKey=PROJECT, projectName='work', workspaceName=name, checkout=checkout)
    entry = dict(id=WORKSPACE, projectId=PROJECT, projectDisplayName='work', projectCustomName=None,
                 projectCustomIconRevision=None, projectRootPath=CWD, workspaceDirectory=CWD,
                 setupStatus=None, projectKind='non_git', workspaceKind='directory', name=name,
                 title=title, pinnedAt=None, metadata={}, background=False, archivingAt=None,
                 status='done', statusEnteredAt=CREATED, activityAt=None, createdAt=CREATED,
                 lastUserMessageAt=None, diffStat=None, scripts=[], project=placement,
                 **source['entryFields'])
    if not legacy:
        entry['updatedAt'] = updated
    return entry


def title_source(legacy):
    path = CATALOG / ('legacy/workspace-title.json' if legacy else 'workspace-title.json')
    source = json.loads(path.read_bytes())
    if source['upstream_version'] != (LEGACY_VERSION if legacy else VERSION):
        raise ValueError('wrong workspace title profile')
    return source


def title_exchange(row, request_id):
    missing = row.get('missing', False)
    target = 'workspace-missing' if missing else WORKSPACE
    request = dict(type='workspace.title.set.request', requestId=request_id,
                   workspaceId=target, title=row['input'])
    title = (row['input'] or '').strip() or None
    payload = dict(requestId=request_id, workspaceId=target, accepted=not missing,
                   title=None if missing else title, error='Workspace not found' if missing else None)
    return request, dict(type='workspace.title.set.response', payload=payload)


def specs(legacy):
    source = title_source(legacy)
    cases = []
    title, updated = None, INITIAL
    for n, row in enumerate(source['steps'], 1):
        scenario = 'title-' + row['label']
        request_id = 'rp13b-' + scenario
        before = workspace(title, updated)
        missing = row.get('missing', False)
        write = 'input' in row
        if write:
            method = 'setWorkspaceTitle'
            request, response = title_exchange(row, request_id)
            if not missing:
                title = response['payload']['title']
                updated = '$saved'
        else:
            method = 'fetchWorkspaces'
            request = dict(type='fetch_workspaces_request', requestId=request_id)
            entry = directory_entry(source, title, updated, legacy)
            response = dict(type='fetch_workspaces_response', payload=dict(
                requestId=request_id, entries=[entry], emptyProjects=[], pageInfo=source['pageInfo']))
        if title != row['title'] or (not write and missing):
            raise ValueError('workspace title detached from previous step')
        cases.append(dict(journey=JOURNEY, domain='projects', step=n, boot=row['boot'], method=method,
                          scenario=scenario, negative=missing, exchanges=[[request['type'], response['type']]],
                          workspace=dict(request=request, response=response, before=before,
                                         after=workspace(title, updated))))
    return cases


def link_steps(rows, previous):
    for row in rows:
        start, end = row.pop('fingerprints')
        if not all(re.fullmatch('[a-f0-9]{64}', value) for value in (start, end)):
            raise ValueError('missing workspace file identities')
        row['workspace']['continuous'] = start == previous
        if start != previous:
            row.update(outcome='assertion', assertion_ok=False, success=False)
        previous = end


def check_history(rows, digest, journey=JOURNEY):
    ordered = sorted((r for r in rows if r.get('journey') == journey), key=lambda r: r['step'])
    if not ordered:
        return
    if [r['step'] for r in ordered] != list(range(1, 13)):
        raise ValueError('incomplete journey: ' + journey)
    for peer in ('node', 'rust'):
        previous = digest({'mode': 0o600, 'data': [workspace(None, INITIAL)]})
        for row in ordered:
            obs = row[peer]
            summary = obs['workspace']
            # A real boot-time rewrite is a reported difference. A claim that
            # the files were unchanged with contradictory digests is invalid.
            if summary['continuous'] and summary['before_sha256'] != previous:
                raise ValueError('discontinuous workspace evidence: ' + row['case_id'])
            previous = obs['disk_sha256']


def check(case, row, digest):
    spec = case['workspace']
    summary = row['workspace']
    flags = {'project_unchanged', 'timestamp_ok', 'continuous', 'wire', 'sdk', 'result'}
    if (not isinstance(summary, dict) or set(summary) != flags | {'change', 'before_sha256', 'timestamp_format'}
            or summary['timestamp_format'] not in ('millis', 'submillis', 'other')
            or any(type(summary[k]) is not bool for k in flags)
            or summary['change'] not in ('same', 'other', 'replaced')
            or not isinstance(summary['before_sha256'], str)
            or not re.fullmatch('[a-f0-9]{64}', summary['before_sha256'])):
        raise ValueError('invalid workspace title observation')
    if summary['change'] == 'same' and summary['before_sha256'] != row['disk_sha256']:
        raise ValueError('workspace changed despite unchanged identity')
    if not row['assertion_ok']:
        return
    replies = [spec['response']]
    if case.get('watch', {}).get('event'):
        replies.insert(0, case['watch']['event'])
    trace = [{'direction': 'in', 'message': spec['request']}]
    trace.extend({'direction': 'out', 'message': reply} for reply in replies)
    writes = case['method'] == 'setWorkspaceTitle' and not case['negative']
    if (not all(summary[k] for k in flags) or summary['timestamp_format'] != 'millis'
            or summary['change'] != ('replaced' if writes else 'same')
            or summary['before_sha256'] != digest({'mode': 0o600, 'data': [spec['before']]})
            or row['disk_sha256'] != digest({'mode': 0o600, 'data': [spec['after']]})
            or row['trace_sha256'] != digest({'trace': trace, 'wire': replies})):
        raise ValueError('workspace assertion disagrees with disk or session evidence')
