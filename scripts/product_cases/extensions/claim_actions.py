"""Independent checks for the SDK actions that exercise advertised features."""
from functools import lru_cache

from .profiles import LEGACY_VERSION, VERSION, catalog, run
import sdk
import workspace_title
import workspace_watch


@lru_cache(maxsize=2)
def contract(version):
    if version not in (VERSION, LEGACY_VERSION):
        raise ValueError('unknown capability version')
    legacy = version == LEGACY_VERSION
    cases = list(sdk.compile_sdk(sdk.sdk_specs(legacy), legacy=legacy))
    by_scenario = {case['scenario']:case for case in cases}
    selections = {
        'projectList': ('empty-projects', 'listProjects', 'project.list.request', 'project.list.response'),
        'archivedAgentsFilter': ('agents-max', 'fetchAgents', 'fetch_agents_request', 'fetch_agents_response'),
    }
    if not legacy:
        selections['connectedClients'] = ('current-client', 'listConnectedClients',
                                          'daemon.clients.list.request', 'daemon.clients.list.response')
    result = {}
    for feature, (scenario, method, request, response) in selections.items():
        case = by_scenario[scenario]
        if (case['method'] != method or case['exchanges'] != [[request, response]]
                or case['assertion'] != 'sdk' or case.get('negative')):
            raise ValueError('wrong capability contract: ' + feature)
        result[feature] = (case,)
    archive = by_scenario['agents-max']
    if (archive['options']['filter'].get('includeArchived') is not True
            or archive['listing']['entries'] != [] or by_scenario['empty-projects']['listing']['projects'] != []):
        raise ValueError('wrong capability boundary fixture')
    watch = tuple(c for c in cases if c.get('journey') == workspace_watch.JOURNEY)
    if ([c['step'] for c in watch] != list(range(1,13)) or
            [c['watch']['open'] for c in watch if c['watch']['open']] != ['A','B'] or
            [c['watch']['release'] for c in watch if c['watch']['release']] != ['A','B'] or
            {c['watch']['notify'] for c in watch} != {None,'A','B'}):
        raise ValueError('incomplete subscription lifecycle')
    result['ownedSubscriptions'] = watch
    return result


def check_action(version, feature, rows):
    cases = contract(version).get(feature)
    if not cases:
        raise ValueError('no reviewed action for this version: ' + feature)
    checked = run.dispatch.checked_batch(cases, rows)
    different, positive = [], []
    for case, row in zip(cases, checked, strict=True):
        differences = run.differences(row['node'], row['rust'], case)
        if row['differences'] != differences or row['status'] != ('different' if differences else 'matched'):
            raise ValueError('mislabeled claim evidence')
        if differences:
            different.append(row['case_id'])
        elif row['kind'] == 'positive' and all(row[side]['success'] is True for side in ('node','rust')):
            positive.append(row['case_id'])
    if feature == 'ownedSubscriptions':
        workspace_title.check_history(checked, catalog.digest, workspace_watch.JOURNEY)
    # No archived record or project exists in the two empty directory fixtures.
    # These are valid boundary observations, never a nonempty success witness.
    boundary = feature in ('projectList','archivedAgentsFilter')
    return dict(case_ids=[c['case_id'] for c in cases], different=different, positive=positive,
                boundary=boundary, witness=bool(positive) and not different and not boundary)


def actions(version, results):
    index = {row['case_id']:row for row in results}
    if len(index) != len(results):
        raise ValueError('duplicate capability action')
    checks = {}
    for feature, cases in contract(version).items():
        if any(c['case_id'] not in index for c in cases):
            raise ValueError('missing capability action: ' + feature)
        # Public rows are grouped by API owner. Restore the reviewed journey order.
        checks[feature] = check_action(version, feature, [index[c['case_id']] for c in cases])
    return checks
