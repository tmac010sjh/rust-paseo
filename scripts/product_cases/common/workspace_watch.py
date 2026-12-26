"""One connection, overlapping owned subscriptions and versioned title notifications."""
import json
import re

from oracle import CATALOG
from workspace_title import INITIAL, directory_entry, workspace, title_exchange, title_source

JOURNEY = 'workspace-watch'
ENTRY = {'A': 'observeWorkspaces', 'B': 'fetchWorkspaces'}


def specs(legacy):
    directory = title_source(legacy)
    source = CATALOG / ('legacy/workspace-watch.json' if legacy else 'workspace-watch.json')
    profile = json.loads(source.read_bytes())
    if profile['upstream_version'] != directory['upstream_version']:
        raise ValueError('wrong workspace subscription version')
    title, updated = None, INITIAL
    active = []
    for n, row in enumerate(profile['steps'], 1):
        scenario = 'watch-' + row['label']
        request_id = 'rp13b-' + scenario
        before = workspace(title, updated)
        opening, releasing, notify = (row.get(k) for k in ('open', 'release', 'notify'))
        failure = row.get('missing', False) or row['label'] == 'bad-cursor'
        event = None
        if 'input' in row:
            method = 'setWorkspaceTitle'
            request, response = title_exchange(row, request_id)
            if not failure:
                title, updated = response['payload']['title'], '$saved'
            if notify:
                if failure or active != [notify]:
                    raise ValueError('update routed to an inactive workspace subscription')
                event = dict(type='workspace_update', payload=dict(
                    subscriptionId='$owner-' + notify, kind='upsert',
                    workspace=directory_entry(directory, title, updated, legacy)))
        elif releasing:
            method = ENTRY[releasing]
            active.remove(releasing)
            ids = dict(requestId='$release-' + releasing, subscriptionId='$owner-' + releasing)
            request = dict(type='subscription.release.request', **ids)
            response = dict(type='subscription.release.response', payload=ids)
        else:
            method = ENTRY[opening] if opening else 'fetchWorkspaces'
            request = dict(type='fetch_workspaces_request', requestId=request_id)
            if opening or failure:
                request.update(subscribe={}, page=row['page'])
            if failure:
                response = dict(type='rpc_error', payload=dict(requestId=request_id,
                                requestType=request['type'], code='invalid_cursor',
                                error='Invalid fetch_workspaces cursor'))
            else:
                entry = directory_entry(directory, title, updated, legacy)
                payload = dict(requestId=request_id, entries=[entry], emptyProjects=[],
                               pageInfo=directory['pageInfo'])
                if opening:
                    active.append(opening)
                    payload['subscriptionId'] = '$owner-' + opening
                response = dict(type='fetch_workspaces_response', payload=payload)
        if row['title'] != title:
            raise ValueError('subscription step detached from previous title')
        watch = dict(open=opening, release=releasing, active=active.copy(), notify=notify, event=event)
        yield dict(journey=JOURNEY, domain='projects', step=n, boot=1, method=method,
                   scenario=scenario, negative=failure, exchanges=[[request['type'], response['type']]],
                   events=['workspace_update'] if event else [], watch=watch,
                   workspace=dict(request=request, response=response, before=before,
                                  after=workspace(title, updated)))
    if active:
        raise ValueError('unreleased workspace subscription')


def links(case):
    watch = case['watch']
    if watch['open']:
        return ['api:client:OwnedSubscription.subscribe']
    if watch['release']:
        return ['api:client:OwnedSubscription.release']
    return []


def check(case, row, digest):
    data = row['watch']
    counts = {'snapshots', 'updates', 'wire_updates'}
    if (not isinstance(data, dict) or set(data) != counts | {'active', 'identities', 'callbacks_sha256'}
            or any(type(data[k]) is not int or data[k] < 0 for k in counts)
            or type(data['identities']) is not bool
            or data['active'] not in ([], ['A'], ['B'], ['A', 'B'])
            or not isinstance(data['callbacks_sha256'], str)
            or not re.fullmatch('[a-f0-9]{64}', data['callbacks_sha256'])):
        raise ValueError('invalid workspace subscription observation')
    if not row['assertion_ok']:
        return
    spec = case['watch']
    callbacks = []
    if spec['open']:
        callbacks.append(dict(slot=spec['open'], type='snapshot', value=case['workspace']['response']['payload']))
    if spec['notify']:
        callbacks.append(dict(slot=spec['notify'], type='update', value=spec['event']))
    updates = int(bool(spec['notify']))
    if (data != dict(active=spec['active'], identities=True, snapshots=int(bool(spec['open'])),
                     wire_updates=updates, updates=updates, callbacks_sha256=digest(callbacks))
            or row['sequence'].count('out:workspace_update') != updates):
        raise ValueError('workspace callback or live handles disagree with subscription')
