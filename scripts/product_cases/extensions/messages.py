"""Observe Pi deliveries separately from queue admissions in the official SDK."""
import hashlib
import json
from pathlib import Path
import re
import shutil
import subprocess
import tempfile

from . import evidence, journey
from .profiles import HERE, VERSION, unique
from oracle import isolated_env
from sdk import child, endpoint


RESTART = ('reconnect', 'reopen', 'resume', 'resumed', 'default', 'before-release', 'release', 'after-release')
STEPS = ('connect', 'hold', 'active', 'queue', 'steer', 'before-interrupt', 'interrupt', 'after-interrupt',
         'retry', 'conflict', 'foreign', 'history', *RESTART)
# Exact SHA-256 of each running, steerable Pi admission's UTF-8 guidance, on both Node versions.
GUIDANCE = {
    'foreign': '46f40552176c3650b0ec578cf033c7903771c6bc052c9bb8430042c612afe495',
    'queue': '2c1e3cc7b562b5c9be2d3071dc096fa3e6fa2d4e4636987e5dacadb5666a22ea',
    'steer': 'dc3582b75a58592fc239a68366928e025e9331e63de2a23615c16277b8f83bec',
    'interrupt': 'cdcb214d9b2224614fefd7d5b256d4185fb9b5687d1b81d01b50849ef0b370e4',
}


def _first_transcript(root, node):
    pattern = 'pi-*.jsonl' if node else '.paseo/provider-sessions/*.jsonl'
    delivered = []
    for path in root.glob(pattern):
        if path.is_symlink() or not path.is_file() or not path.resolve().is_relative_to(root):
            raise ValueError('invalid Pi transcript path')
        lines = path.read_text().splitlines()
        if len(lines) > 1:
            delivered.append([json.loads(line, object_pairs_hook=unique) for line in lines])
    if len(delivered) != 1 or delivered[0][1]['message']['content'] != 'hold':
        raise ValueError('missing or ambiguous first Pi transcript')
    return delivered[0]


def side(version, profile, cli=None):
    node, runtime = profile['oracle'][0], profile['runtime']
    with tempfile.TemporaryDirectory(prefix='rp13l-send-') as tmp:
        root = Path(tmp)
        home = root / '.paseo'
        for folder in (home, root / 'static', root / 'empty', root / 'project'):
            folder.mkdir(mode=0o700)
        config = home / 'config.json'
        initial = json.dumps(journey.initial(1)).encode()
        config.write_bytes(initial)
        config.chmod(0o600)
        peer = root / 'empty/pi'
        shutil.copyfile(HERE / 'message_peer.py', peer)
        peer.chmod(0o500)
        # Node's JSONL RPC tree-kill uses ps --ppid when stopping its private Pi child.
        (root / 'empty/ps').symlink_to('/usr/bin/ps')
        env = dict(isolated_env(home), HOME=tmp, PATH=str(root / 'empty'),
                   GIT_CONFIG_GLOBAL='/dev/null', GIT_CONFIG_NOSYSTEM='1')
        args = ([node, HERE / 'rust_status.mjs', runtime] if cli is None else
                [cli, '--home', home, 'daemon', 'start', '--foreground', '--listen', '127.0.0.1:0', '--json'])
        rows = []
        for boot in (1, 2):
            with child(args, root, env, umask=0o077) as daemon:
                address = endpoint(daemon, home)
                worker = subprocess.run([node, HERE / 'messages.mjs', runtime, address, version, str(boot)],
                                        cwd=root, env=env, umask=0o077, timeout=60,
                                        stdin=subprocess.DEVNULL, capture_output=True)
                if daemon.poll() is not None:
                    raise RuntimeError(f'{version} message daemon exited early')
                if worker.returncode:
                    line = re.fullmatch(rb'message observation failed at ([0-9]+|wait-[a-z]+)\n', worker.stderr)
                    where = line[1].decode() if line else 'worker'
                    raise RuntimeError(f'{version} message boot {boot} failed at {where}')
                page = json.loads(worker.stdout, object_pairs_hook=unique)
            if (daemon.returncode or config.read_bytes() != initial or peer.is_symlink()
                    or peer.read_bytes() != (HERE / 'message_peer.py').read_bytes()):
                raise ValueError('unclean shutdown or message fixture changed')
            commands = [json.loads(s, object_pairs_hook=unique) for s in (root / 'commands').read_text().splitlines()]
            if commands != page[-1]['result']['commands']:
                raise ValueError('late Pi command')
            if boot == 1:
                transcript = _first_transcript(root, cli is None)
                native = transcript[1]['id']
                (root / 'native-first.sha256').write_text(hashlib.sha256(native.encode()).hexdigest())
            rows.extend(page)
        return rows


def pair(version, node, rust):
    rows = []
    for step, left, right in zip(STEPS, node, rust, strict=True):
        cid = evidence.case_id(version, 'sdk.messages.' + step)
        boot = 2 if step in RESTART else 1
        for row in (left, right):
            if (set(row) != {'case_id', 'step', 'boot', 'result'} or row['case_id'] != cid
                    or row['step'] != step or type(row['boot']) is not int or row['boot'] != boot):
                raise ValueError('misattributed message observation')
        a, b = left['result'], right['result']
        rows.append(dict(case_id=cid, boot=boot, step=step, node=a, rust=b, differences=evidence.delta(a, b)))
    return rows


def _timeline(version, node, reopened, commands):
    rebuilt = node and reopened and version != VERSION
    closed = node and reopened and version == VERSION
    # Only the modern Node reopen returns the stored, closed agent snapshot.
    pi_session = node and not closed
    flags = dict(supportsStreaming=not closed, supportsSessionPersistence=True,
                 supportsDynamicModes=pi_session, supportsMcpServers=False, supportsReasoningStream=not closed,
                 supportsToolInvocations=True, supportsRewindConversation=pi_session,
                 supportsRewindFiles=False, supportsRewindBoth=False)
    if pi_session:
        flags['supportsSessionListing'] = True
        if version == VERSION:
            flags['supportsAppendSystemPrompt'] = True
    fields = ('archivedAt attentionReason attentionTimestamp availableModes capabilities createdAt currentModeId '
              'cwd effectiveThinkingOptionId id labels lastUserMessageAt metadata model pendingPermissions '
              'persistence provider requiresAttention status title updatedAt workspaceId').split()
    defaults = {layer: dict(model=None, effectiveThinkingOptionId=None) for layer in ('wire', 'sdk')}
    if node:
        for values in defaults.values():
            values.update(thinkingOptionId=None, runtimeInfo=dict(model='offline/rp13l'))
        fields.extend('controls features options runtimeInfo thinkingOptionId'.split())
        if not closed:
            fields.extend(('activeTurn', 'usageScopeKey'))
        if version == VERSION:
            fields.append('waitingOn')
    steps = ['hold', 'queue', 'steer', 'interrupt']
    if node:
        steps.append('foreign')
    entries = []
    for seq, step in enumerate(steps, 1):
        if step == 'hold':
            item = dict(type='user_message', text='hold', messageId='$piEntry' if rebuilt else 'rp13l-hold')
            if not rebuilt:
                item['clientMessageId'] = 'rp13l-hold'
        else:
            text = 'message-' + step
            sender = dict(id='$sender', serverId='offline-source') if step == 'foreign' else dict(
                id='$sender', title='rp13l-source')
            item = dict(type='tool_call', callId='paseo-agent-message:rp13l-' + step,
                        agentMessage=dict(event='message', sender=sender, text=text),
                        name='agent_message', status='completed', error=None,
                        detail=dict(type='plain_text', text=text, icon='bot'))
        entry = dict(provider='pi', item=item, timestamp='$newTime' if rebuilt else '$time',
                     seqStart=seq, seqEnd=seq, sourceSeqRanges=[dict(startSeq=seq, endSeq=seq)], collapsed=[])
        if not rebuilt:
            turn = (1, 1, 1, 2, 3) if node else (1, 2, 2, 2)
            entry['turnId'] = '$turn' + str(turn[seq - 1])
            if node and seq >= 3:
                entry['turnMetrics'] = [dict(label='Model', value='offline/rp13l')]
        entries.append(entry)
    n = len(entries)
    epoch = '$newEpoch' if reopened and not closed else '$epoch'
    meta = dict(direction='tail', projection='projected', epoch=epoch, reset=False, staleCursor=False, gap=False,
                window=dict(minSeq=1, maxSeq=n, nextSeq=n+1), startCursor=dict(epoch=epoch, seq=1),
                endCursor=dict(epoch=epoch, seq=n), hasOlder=False, hasNewer=False, error=None)
    if version == VERSION or not node:
        meta['activeSegmentStartSeq'] = 0
    if version == VERSION:
        meta['retirements'] = []
    result = dict(sequence=['in:fetch_agent_timeline_request', 'raw:fetch_agent_timeline_response',
                            'sdk:fetch_agent_timeline_response'],
                  request=dict(direction='tail', limit=100, projection='projected'), meta=meta, entries=entries,
                  agentFields=sorted(fields), agentCapabilities=dict(wire=flags, sdk=flags.copy()),
                  agentModes={layer: dict(currentModeId=None, availableModes=[]) for layer in ('wire', 'sdk')},
                  agentDefaults=defaults, agentStatus='closed' if closed else 'idle', commands=commands)
    if reopened:
        result['restoredStatus'] = result['agentStatus']
    return result


def _expected(version, node):
    features = dict(agentMessageProvenance=True, agentMessageBatching=True, agentActiveTurnBehaviors=True,
                    nonAgentMessageQueue=True)
    sequence = ['in:send_agent_message_request', 'raw:send_agent_message_response', 'sdk:send_agent_message_response']
    hold = [dict(command='prompt', message='hold')]
    abort = dict(command='abort', message='')

    def batch(command, *steps):
        parts = []
        for step in steps:
            origin = ' source-agent-title="rp13l-source"'
            if step == 'foreign':
                origin = ' source-server-id="offline-source"'
            elif node and step in ('default', 'release'):
                origin = ''
            text = 'message-' + step
            parts.append(f'{text}\n\n<paseo-message kind="agent-message" message-id="rp13l-{step}" '
                         f'source-agent-id="$sender"{origin} length="{len(text)}"/>')
        return dict(command=command, message='\n\n'.join(parts))

    before = [*hold, batch('steer', 'queue', 'steer')] if node else hold
    final = batch('prompt', 'interrupt') if node else batch('prompt', 'queue', 'steer', 'interrupt')
    delivered = [*before, abort, final]
    saved = [*delivered, batch('prompt', 'foreign')] if node else delivered
    resumed = [*saved, *hold]
    default_steer = node and version == VERSION
    pending = [*resumed, batch('steer', 'default')] if default_steer else resumed
    released = batch('prompt', 'release') if default_steer else batch('prompt', 'default', 'release')
    accepted = dict(agentId='$target', accepted=True, error=None)
    cases = {
        'active': dict(source='idle', destination='running', commands=hold),
        'before-interrupt': dict(destination='running', commands=before),
        'after-interrupt': dict(destination='idle', commands=delivered),
        'history': _timeline(version, node, False, saved),
        'reopen': _timeline(version, node, True, saved),
        'resumed': dict(source='closed' if node else 'idle', destination='running', commands=resumed),
        'before-release': dict(destination='running', commands=pending),
        'after-release': dict(destination='idle', commands=[*pending, abort, released]),
    }
    for connect, step in [('connect', 'hold'), ('reconnect', 'resume')]:
        wire, sdk = features.copy(), features.copy()
        if version == VERSION or not node:
            wire['agentMessageQueue'] = True
        if version == VERSION:
            sdk['agentMessageQueue'] = True
        cases[connect] = dict(wire=wire, sdk=sdk)
        cases[step] = dict(sequence=sequence, request=dict(text='hold', messageId='rp13l-' + step),
                           reply=accepted, output={})
    for step, requested in [('queue', 'queue'), ('steer', 'steer'), ('interrupt', 'interrupt'),
                            ('foreign', 'queue'), ('default', None), ('release', 'interrupt')]:
        request = dict(text='message-' + step, messageId='rp13l-' + step, sourceAgentId='$sender')
        if requested:
            request['activeTurnBehavior'] = requested
        if step == 'foreign':
            request['sourceAgentServerId'] = 'offline-source'
            if not node:
                cases[step] = dict(sequence=[sequence[0], 'raw:rpc_error', 'sdk:rpc_error'], request=request,
                                   reply=dict(requestType='send_agent_message_request', code='permission_denied',
                                              error='89c806e97e5361d3614586044bd628e6b3b50580f14017c6b54f8645287a30aa'),
                                   output=dict(name='DaemonRpcError', code='permission_denied',
                                               error='51a67fedf925d07a58a48f1eea04276789ed321ee8d7c2de3b58a00224ef520d'))
                continue
        behavior = requested or ('steer' if default_steer else 'queue')
        if not node and step == 'steer':
            behavior = 'queue'
        output = dict(deliveryStatus='queued', activeTurnBehavior=behavior)
        if node:
            output['guidance'] = GUIDANCE['foreign' if step == 'foreign' else behavior]
        if version == VERSION:
            output['messageId'] = request['messageId']
        reply = dict(accepted, **output)
        if not node:
            reply['messageId'] = request['messageId']
        cases[step] = dict(sequence=sequence, request=request, reply=reply, output=output)
    cases['queue']['commands'] = hold
    request = cases['queue']['request']
    replay = {} if node else dict(guidance='a1828cb95727900f7ecb45daf7c1172baabed1d1a88f0ba239563133c264455b',
                                  messageId='rp13l-queue')
    reply = dict(accepted, **replay)
    if version != VERSION:
        replay.pop('messageId', None)
    cases['retry'] = dict(sequence=sequence, request=request, reply=reply, output=replay, commands=delivered)
    error = ('c7d916270db2c99d7c3cc54dd74eb794a012e3fbc4494dfdb0068b92a961154b' if node else
             'b9c1b26ccb57e4e7e8878c9202b03ee2c85219fb12ac9f68a39cd2530c0dabf5')
    cases['conflict'] = dict(sequence=sequence, request=dict(request, text='message-conflict'),
                             reply=dict(agentId='$target', accepted=False, error=error),
                             output=dict(name='Error', error=error), commands=delivered)
    return [dict(case_id=evidence.case_id(version, 'sdk.messages.' + step), step=step,
                 boot=2 if step in RESTART else 1, result=cases[step]) for step in STEPS]


def execute(version, profile, cli):
    rows = pair(version, side(version, profile), side(version, profile, cli))
    review(version, rows)
    return rows


def expected_rows(version):
    return pair(version, _expected(version, True), _expected(version, False))


def _changed_paths(path, actual, expected):
    """Walk only contract keys and indices. Never report peer-supplied keys or values."""
    if isinstance(expected, dict) and isinstance(actual, dict):
        for key, value in expected.items():
            if key not in actual:
                yield f'{path}.{key} (missing)'
            else:
                yield from _changed_paths(f'{path}.{key}', actual[key], value)
        if actual.keys() - expected.keys():
            yield f'{path}.<extra>'
    elif isinstance(expected, list) and isinstance(actual, list):
        if len(actual) != len(expected):
            yield f'{path}.length'
        for index, (got, want) in enumerate(zip(actual, expected)):
            yield from _changed_paths(f'{path}[{index}]', got, want)
    elif evidence.DIGEST(actual) != evidence.DIGEST(expected):
        yield path


def _changed_fields(actual, wanted):
    changes = []
    for side in ('node', 'rust'):
        receipt = actual.get(side) if isinstance(actual, dict) else None
        changes.extend(_changed_paths(side, receipt, wanted[side]))
    return ', '.join(changes) or 'row'


def review(version, rows):
    expected = expected_rows(version)
    changes = []
    for actual, wanted in zip(rows, expected, strict=True):
        if evidence.DIGEST(actual) != evidence.DIGEST(wanted):
            # Keep both history and reopen diagnostics from this same pair of runs.
            changes.append(f"{wanted['case_id']} ({_changed_fields(actual, wanted)})")
    if changes:
        raise ValueError("missing or changed message observation at " + ', '.join(changes))
    return dict(case_ids=[r['case_id'] for r in rows],
                different=[r['case_id'] for r in rows if r['differences']], witness=False)
