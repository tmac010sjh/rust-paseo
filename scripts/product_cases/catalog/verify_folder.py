"""Real same-connection directory refresh evidence and negative controls."""
from collections import Counter

import run
from process import differences
from sdk import side


def check_folder(plan, rows, identity, rejects, *, legacy=False):
    prefix = 'legacy:' if legacy else ''
    subset = [i for i in plan if i['behavior_id'] == prefix + 'api:client:DaemonClientCore.listDirectory']
    found = [r for r in rows if r.get('journey') == 'folder-refresh']

    def summarize(data):
        return run.summarize(subset, 'projects', identity, data, legacy=legacy, focused=True)

    report = summarize(found)
    cases = {c['scenario']: c for c in subset[0]['cases']}
    by_name = {r['scenario']: r['node'] for r in found}
    if ([r['step'] for r in found] != list(range(1, 25))
            or {r['boot'] for r in found} != {1}
            or Counter(x['folder']['result'] for x in by_name.values()) != {'listed': 22, 'enoent': 2}
            or {r['scenario'] for r in found if r['kind'] == 'rejection'} != {
                'folder-rename-old', 'folder-delete-old'}
            or any(r['related'] != [prefix + 'ws:session.in:file_explorer_request',
                                    prefix + 'ws:session.out:file_explorer_response'] for r in found)):
        raise AssertionError('missing or misassociated directory refresh')
    sibling = ['right-child', 'rename-sibling', 'delete-sibling', 'recreate-sibling']
    changed = ['rename-new', 'delete-old', 'recreate-empty', 'recreate-refresh']
    for names, count in [(sibling, 1), (changed, 4)]:
        if len({by_name['folder-' + n]['disk_sha256'] for n in names}) != count:
            raise AssertionError('sibling or recreated path has unexpected disk history')
    expected = 'file' if legacy else 'directory'
    other = 'directory' if legacy else 'file'
    if ([r['node']['folder']['kinds'] for r in found[-6:]] != [[expected, 'directory'], ['file'],
            ['directory'], [expected, 'directory'], ['file', 'directory'], ['directory']]
            or by_name['folder-link-directory']['disk_sha256'] != by_name['folder-link-restored']['disk_sha256']
            or not all(r['node']['assertion_ok'] for r in found)):
        raise AssertionError('wrong directory link type or target history')
    rejects('missing directory step', summarize, found[:-1])
    rejects('mislinked directory', summarize,
            [dict(found[0], related=[]), *found[1:]])
    rejects('partial folder run', side, list(cases.values())[1:], None)
    for name, field, value in [
            ('link-directory', 'kinds', [other, 'directory']), ('link-dangling', 'kinds', [expected, 'directory']),
            ('link-file', 'kinds', ['directory', 'directory']), ('link-removed', 'order', [0, 0]),
            ('root', 'order', [1, 0, 2, 3, 4, 5]), ('hidden', 'order', [False]),
            ('rename-old', 'result', 'listed'), ('delete-old', 'result', 'rpc-error'),
            ('recreate-empty', 'order', None), ('recreate-refresh', 'exact', False),
            ('right-child', 'aligned', False), ('rename-sibling', 'unchanged', False)]:
        key = 'folder-' + name
        real = by_name[key]
        bad = dict(real, folder=dict(real['folder'], **{field: value}))
        rejects('same bad folder ' + field, differences, bad, bad, cases[key])
    for name in ('folder-delete-old', 'folder-recreate-empty'):
        bad = dict(by_name[name], disk_sha256='0' * 64)
        rejects('folder disk digest', differences, bad, bad, cases[name])
    print(f'real {report["upstream_version"]} Node/Rust folder refresh: {report["matched"]}/{len(found)} matched; '
          'rename, delete, recreate, sibling and missing path checked')
