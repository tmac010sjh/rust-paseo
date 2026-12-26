"""Two completed schedules. Never create, start or dispatch work."""
import hashlib
import json
import re
import stat

from stored_agents import full_id, stamp

JOURNEY = 'schedule-history'
TASK = 'z-done'
CONTROL = 'a-keep'
MISSING = 'rp13b-missing'
EDIT = '$edit'
BEFORE = 'initial'
UPDATED = 'edited'
REMOVED = 'removed'
PATCH = {'name': '  已核对 二  ', 'prompt': '  离线\n记录  ', 'maxRuns': None}
CONFLICT = f'Schedule {TASK} is already completed'
BAD_TARGET = 'new-agent config updates are only valid for new-agent target schedules'
NOT_FOUND = 'Schedule not found: '
# Name, operation, ID, patch, expected RPC error. No dispatch or provider configuration.
STEPS = (
    (1, 'list', 'list', None, {}, None),
    (1, 'detail', 'inspect', TASK, {}, None),
    (1, 'chronology', 'logs', TASK, {}, None),
    (1, 'completed', 'pause', TASK, {}, CONFLICT),
    (1, 'missing', 'resume', MISSING, {}, NOT_FOUND + MISSING),
    (1, 'empty-prompt', 'update', TASK, {'prompt': ' \t '}, 'Schedule prompt is required'),
    (1, 'incompatible', 'update', TASK, {'newAgentConfig': {'archiveOnFinish': True}}, BAD_TARGET),
    (1, 'unchanged', 'inspect', TASK, {}, None),
    (1, 'edit', 'update', TASK, PATCH, None),
    (1, 'readback', 'inspect', TASK, {}, None),
    (2, 'reopen', 'inspect', TASK, {}, None),
    (2, 'summary', 'list', None, {}, None),
    (2, 'preserved', 'logs', TASK, {}, None),
    (2, 'delete', 'delete', TASK, {}, None),
    (2, 'deleted', 'inspect', TASK, {}, NOT_FOUND + TASK),
    (2, 'repeat', 'delete', TASK, {}, None),
    (2, 'gone', 'logs', TASK, {}, NOT_FOUND + TASK),
    (2, 'survivor', 'list', None, {}, None),
    (3, 'still-gone', 'inspect', TASK, {}, NOT_FOUND + TASK),
    (3, 'control', 'inspect', CONTROL, {}, None),
    (3, 'empty-logs', 'logs', CONTROL, {}, None),
    (3, 'retry', 'list', None, {}, None),
)


def records(state):
    edited = state == UPDATED
    target = dict(type='agent', agentId=full_id('9000009'))
    # Store runs newest first. Only scheduleLogs must invert that order.
    runs = [dict(id='late', scheduledFor=stamp(6), startedAt=stamp(6), endedAt=stamp(7),
                 status='failed', agentId=None, workspaceId=None, output=None, error='离线'),
            dict(id='early', scheduledFor=stamp(4), startedAt=stamp(4), endedAt=stamp(5),
                 status='succeeded', agentId=target['agentId'], output='一\n二', error=None)]
    first = dict(id=TASK, name='已核对 二' if edited else '复查', prompt='离线\n记录' if edited else '历史',
                 cadence=dict(type='every', everyMs=60000), target=target, status='completed',
                 createdAt=stamp(1), updatedAt=EDIT if edited else stamp(8), nextRunAt=None,
                 lastRunAt=stamp(6), pausedAt=None, expiresAt=stamp(9), maxRuns=None if edited else 2, runs=runs)
    second = dict(first, id=CONTROL, name=None, prompt='对照', createdAt=stamp(2), updatedAt=stamp(3),
                  lastRunAt=None, expiresAt=stamp(3), maxRuns=1, runs=[])
    return [second] if state == REMOVED else [first, second]


def pin(value):
    return hashlib.sha256(json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def specs():
    state = BEFORE
    for n, (boot, name, op, identifier, params, error) in enumerate(STEPS, 1):
        scenario = 'schedule-' + name
        rid = 'rp13b-' + scenario
        request = dict(type='schedule/' + op, requestId=rid, **params)
        if identifier:
            request['scheduleId'] = identifier
        previous = state
        state = {'edit': UPDATED, 'delete': REMOVED}.get(name, state)
        data = {item['id']: item for item in records(state)}
        payload = dict(requestId=rid, error=error)
        if error:
            payload.update(requestType=request['type'], code='schedule_request_failed')
        elif op == 'list':
            payload['schedules'] = [{k: v for k, v in obj.items() if k != 'runs'} for obj in data.values()]
        elif op == 'logs':
            payload['runs'] = sorted(data[identifier]['runs'], key=lambda run: run['startedAt'])
        elif op == 'delete':
            payload['scheduleId'] = identifier
        else:
            payload['schedule'] = data[identifier]
        reply = dict(type='rpc_error' if error else request['type'] + '/response', payload=payload)
        change = {'edit': 'replaced', 'delete': 'removed'}.get(name, 'same')
        yield dict(domain='services', journey=JOURNEY, step=n, boot=boot, scenario=scenario,
                   method='schedule' + op.capitalize(), negative=error is not None,
                   exchanges=[[request['type'], reply['type']]], schedule=dict(
                       request=request, response=reply, before=previous, after=state, change=change,
                       start=disk(previous, pin), end=disk(state, pin)))


def disk(state, digest):
    def entry(item):
        data = json.dumps(item, ensure_ascii=False, indent=2).encode()
        return {'mode': 0o600, 'bytes': hashlib.sha256(data).hexdigest()}
    return digest({obj['id']: entry(obj) for obj in records(state)})


def identity(home):
    directory = home / 'schedules'
    if not stat.S_ISDIR(directory.lstat().st_mode):
        raise ValueError('unsafe schedule directory')
    marks = {}
    for file in directory.iterdir():
        s = file.lstat()
        if (file.name not in (TASK + '.json', CONTROL + '.json') or not stat.S_ISREG(s.st_mode)
                or s.st_nlink != 1 or s.st_size > 16384):
            raise ValueError('unexpected schedule file')
        marks[file.stem] = ':'.join(map(str, [s.st_dev, s.st_ino, s.st_mode, s.st_mtime_ns,
                                              s.st_ctime_ns, hashlib.sha256(file.read_bytes()).hexdigest()]))
    return hashlib.sha256(json.dumps(marks, sort_keys=True, separators=(',', ':')).encode()).hexdigest()


def seed(home):
    directory = home / 'schedules'
    directory.mkdir(mode=0o700)
    for item in records(BEFORE):
        path = directory / (item['id'] + '.json')
        path.write_bytes(json.dumps(item, ensure_ascii=False, indent=2).encode())
        path.chmod(0o600)
    return identity(home)


def link(rows, previous, home):
    for index, row in enumerate(rows):
        start, end = row.pop('fingerprints')
        if not all(re.fullmatch('[a-f0-9]{64}', s) for s in (start, end)):
            raise ValueError('missing schedule identities')
        same = previous == start
        stopped = index == len(rows) - 1
        row['schedule']['continuous'] = same
        if stopped:
            row['schedule']['shutdown'] = identity(home) == end
        if not same or not row['schedule'].get('shutdown', True):
            row.update(outcome='assertion', assertion_ok=False, success=False)
        previous = end
    return previous


def check(case, row, digest):
    spec, evidence = case['schedule'], row['schedule']
    flags = {'continuous', 'exact_bytes', 'control_unchanged', 'timestamp_ok', 'result', 'wire', 'sdk'}
    if case['step'] == len(STEPS) or STEPS[case['step']][0] != case['boot']:
        flags.add('shutdown')
    if (not isinstance(evidence, dict) or evidence.keys() != flags | {'before_sha256', 'change'}
            or any(type(evidence[k]) is not bool for k in flags)
            or not isinstance(evidence['before_sha256'], str)
            or not re.fullmatch('[a-f0-9]{64}', evidence['before_sha256'])
            or evidence['change'] not in ('same', 'replaced', 'removed', 'other')):
        raise ValueError('invalid schedule evidence')
    if (evidence['change'] == 'same' and evidence['control_unchanged']
            and evidence['before_sha256'] != row['disk_sha256']):
        raise ValueError('schedule bytes changed without file change')
    trace = [{'direction': 'in', 'message': spec['request']}, {'direction': 'out', 'message': spec['response']}]
    exact = digest({'trace': trace, 'wire': [spec['response']]})
    if (row['correlated'] != (evidence['wire'] and evidence['sdk'] and row['trace_sha256'] == exact)
            or row['assertion_ok'] and (not all(evidence[k] for k in flags)
                or evidence['change'] != spec['change'] or evidence['before_sha256'] != disk(spec['before'], digest)
                or row['disk_sha256'] != disk(spec['after'], digest))):
        raise ValueError('schedule assertion disagrees with disk, reply or RPC')


def check_history(rows, digest):
    group = sorted((r for r in rows if r.get('journey') == JOURNEY), key=lambda r: r['step'])
    if not group:
        return
    if [(r['step'], r['boot']) for r in group] != [(n, s[0]) for n, s in enumerate(STEPS, 1)]:
        raise ValueError('incomplete schedule history')
    for peer in ('node', 'rust'):
        previous = disk(BEFORE, digest)
        for row in group:
            obs = row[peer]
            if obs['schedule']['continuous'] and obs['schedule']['before_sha256'] != previous:
                raise ValueError('discontinuous schedule history')
            previous = obs['disk_sha256']
