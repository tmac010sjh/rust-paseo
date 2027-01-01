"""Keep service signals, Node-only references and per-surface controls distinct."""
from collections import defaultdict
from functools import lru_cache

from . import evidence, journey
from .profiles import VERSION, LEGACY_VERSION, run
import sdk


@lru_cache(maxsize=2)
def service_cases(version):
    if version not in (VERSION, LEGACY_VERSION):
        raise ValueError('unknown service version')
    legacy = version == LEGACY_VERSION
    methods = {'audioPlayed':'speech', 'cancelDictationStream':'dictation',
               'sendDictationStreamChunk':'dictation', 'finishDictationStream':'dictation',
               'sendBrowserAutomationExecuteResponse':'browser-tools', 'registerBrowserHost':'browser-tools'}
    groups = defaultdict(list)
    for case in sdk.compile_sdk(sdk.sdk_specs(legacy), legacy=legacy):
        if case.get('journey') in ('browser-host','signals-services'):
            groups[methods[case['method']]].append(case)
    if {k:len(v) for k,v in groups.items()} != {'speech':2,'dictation':4,'browser-tools':6}:
        raise ValueError('changed scope operation plan')
    return dict(groups)


def services(version, actions):
    result = {}
    for name, cases in service_cases(version).items():
        ids = [c['case_id'] for c in cases]
        if any(cid not in actions for cid in ids):
            raise ValueError('missing service case: ' + name)
        run.dispatch.checked_batch(cases, [actions[cid] for cid in ids])
        result[name] = ids
    return result


def check_history(version, history, actions, references):
    prefix = {VERSION:'', LEGACY_VERSION:'legacy:'}[version]
    for rows, field, node_only in [(actions,'case_ids',False),(references,'node_only_cases',True)]:
        linked = defaultdict(list)
        for row in rows:
            if row.get('reference_only',False) is not node_only:
                raise ValueError('incorrect reference classification')
            for key in (row['behavior_id'], *row['related']):
                if key.startswith('legacy:') != bool(prefix):
                    raise ValueError('wrong historical evidence version')
                linked[key.removeprefix(prefix)].append(row['case_id'])
        for record in history:
            if record[field] != linked.get(record['upstream'],[]):
                raise ValueError('detached historical evidence')


def pages(version, specific):
    ids = []
    for boot in range(1, len(journey.ACTIONS) + 1):
        for page, path in [('index','/'), ('rp13l-view','/rp13l-view')]:
            key = evidence.case_id(version, f'http.{boot}.{page}')
            row = specific.get(key)
            if (not row or row['case_id'] != key or row['action'] != ['GET',path]
                    or type(row['boot']) is not int or row['boot'] != boot):
                raise ValueError('missing page or fallback probe')
            ids.append(key)
    return ids


def provider(controls, name):
    if name not in ('omp','opencode') or [row['boot'] for row in controls] != [1,2,3]:
        raise ValueError('wrong provider controls')
    items = []
    for row in controls:
        item = dict(boot=row['boot'], case_id=row['case_id'])
        for peer in ('node','rust'):
            item[peer] = {}
            for layer in ('wire','sdk'):
                listing = row[peer][layer]
                by_name = dict(listing)
                if (not listing or len(by_name) != len(listing)
                        or any(type(value) is not bool for value in by_name.values())):
                    raise ValueError('invalid provider observation')
                # Null here means absent from a nonempty, typed list. False means listed but unavailable.
                item[peer][layer] = by_name.get(name)
        items.append(item)
    return items


def mcp_case(version, controls, key):
    expected = [evidence.case_id(version, 'mcp.'+flag) for flag in ('off','on')]
    if (key not in ('mcp.off','mcp.on') or [r['case_id'] for r in controls] != expected
            or any(r['differences'] != evidence.delta(r['node'],r['rust']) for r in controls)):
        raise ValueError('missing or incorrect listener and tool controls')
    return evidence.case_id(version, key)
