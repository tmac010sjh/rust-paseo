"""Replay each peer's message evidence independently of the collection code."""
from copy import deepcopy

from scripts.product_cases.extensions.profiles import catalog


# UTF-8 digests of the guidance and rejections in the two SDK traces.
_GUIDANCE = {
    'queue': '2c1e3cc7b562b5c9be2d3071dc096fa3e6fa2d4e4636987e5dacadb5666a22ea',
    'steer': 'dc3582b75a58592fc239a68366928e025e9331e63de2a23615c16277b8f83bec',
    'interrupt': 'cdcb214d9b2224614fefd7d5b256d4185fb9b5687d1b81d01b50849ef0b370e4',
    'foreign': '46f40552176c3650b0ec578cf033c7903771c6bc052c9bb8430042c612afe495',
    'retry': 'a1828cb95727900f7ecb45daf7c1172baabed1d1a88f0ba239563133c264455b',
}
_CONFLICT = {
    'node': 'c7d916270db2c99d7c3cc54dd74eb794a012e3fbc4494dfdb0068b92a961154b',
    'rust': 'b9c1b26ccb57e4e7e8878c9202b03ee2c85219fb12ac9f68a39cd2530c0dabf5',
}


def _exchange(step, request, side, modern):
    node = side == 'node'
    start = 'in:send_agent_message_request'
    if step == 'foreign' and not node:
        return dict(request=request, sequence=[start, 'raw:rpc_error', 'sdk:rpc_error'],
                    reply=dict(requestType='send_agent_message_request', code='permission_denied',
                               error='89c806e97e5361d3614586044bd628e6b3b50580f14017c6b54f8645287a30aa'),
                    output=dict(name='DaemonRpcError', code='permission_denied',
                                error='51a67fedf925d07a58a48f1eea04276789ed321ee8d7c2de3b58a00224ef520d'))
    sequence = [start, 'raw:send_agent_message_response', 'sdk:send_agent_message_response']
    if step == 'conflict':
        return dict(request=request, sequence=sequence, output=dict(name='Error', error=_CONFLICT[side]),
                    reply=dict(agentId='$target', accepted=False, error=_CONFLICT[side]))
    reply = dict(agentId='$target', accepted=True, error=None)
    if step == 'retry':
        if not node:
            reply.update(messageId=request['messageId'], guidance=_GUIDANCE['retry'])
    elif step not in ('hold', 'resume'):
        behavior = request.get('activeTurnBehavior', 'steer' if modern and node else 'queue')
        if not node and behavior == 'steer':
            behavior = 'queue'
        reply.update(deliveryStatus='queued', activeTurnBehavior=behavior)
        if node:
            reply['guidance'] = _GUIDANCE['foreign' if step == 'foreign' else behavior]
        if modern or not node:
            reply['messageId'] = request['messageId']
    output = {k: reply[k] for k in ('deliveryStatus', 'activeTurnBehavior', 'guidance') if k in reply}
    if modern and 'messageId' in reply:
        output['messageId'] = reply['messageId']
    return dict(request=request, reply=reply, output=output, sequence=sequence)


def _history(sent, node, modern):
    """Build the first page from admitted requests in order, excluding retries."""
    flags = dict(supportsStreaming=True, supportsSessionPersistence=True, supportsReasoningStream=True,
                 supportsToolInvocations=True, supportsMcpServers=False, supportsRewindFiles=False,
                 supportsRewindBoth=False, supportsDynamicModes=node, supportsRewindConversation=node)
    if node:
        flags['supportsSessionListing'] = True
        if modern:
            flags['supportsAppendSystemPrompt'] = True
    fields = ('archivedAt attentionReason attentionTimestamp availableModes capabilities createdAt currentModeId '
              'cwd effectiveThinkingOptionId id labels lastUserMessageAt metadata model pendingPermissions '
              'persistence provider requiresAttention status title updatedAt workspaceId').split()
    if node:
        fields.extend('activeTurn controls features options runtimeInfo thinkingOptionId usageScopeKey'.split())
        if modern:
            fields.append('waitingOn')
    entries = []
    turns = (1, 1, 1, 2, 3) if node else (1, 2, 2, 2)
    for seq, (request, turn) in enumerate(zip(sent, turns, strict=True), 1):
        text, key = request['text'], request['messageId']
        if seq == 1:
            item = dict(type='user_message', text=text, messageId=key, clientMessageId=key)
        else:
            sender = dict(id=request['sourceAgentId'])
            if 'sourceAgentServerId' in request:
                sender['serverId'] = request['sourceAgentServerId']
            else:
                sender['title'] = 'rp13l-source'
            item = dict(type='tool_call', callId='paseo-agent-message:' + key, name='agent_message',
                        status='completed', error=None, detail=dict(type='plain_text', text=text, icon='bot'),
                        agentMessage=dict(event='message', sender=sender, text=text))
        entry = dict(provider='pi', timestamp='$time', seqStart=seq, seqEnd=seq, collapsed=[], item=item,
                     turnId=f'$turn{turn}', sourceSeqRanges=[dict(startSeq=seq, endSeq=seq)])
        if node and seq >= 3:
            entry['turnMetrics'] = [dict(label='Model', value='offline/rp13l')]
        entries.append(entry)
    n = len(entries)
    meta = dict(direction='tail', projection='projected', epoch='$epoch', reset=False, staleCursor=False,
                gap=False, hasOlder=False, hasNewer=False, error=None, window=dict(minSeq=1, maxSeq=n, nextSeq=n+1),
                startCursor=dict(epoch='$epoch', seq=1), endCursor=dict(epoch='$epoch', seq=n))
    if modern or not node:
        meta['activeSegmentStartSeq'] = 0
    if modern:
        meta['retirements'] = []
    # No model was requested. Only Node reports the offline Pi process's model.
    defaults = (dict(model=None, thinkingOptionId=None, effectiveThinkingOptionId=None,
                     runtimeInfo=dict(model='offline/rp13l')) if node else
                dict(model=None, effectiveThinkingOptionId=None))
    return dict(sequence=['in:fetch_agent_timeline_request', 'raw:fetch_agent_timeline_response',
                          'sdk:fetch_agent_timeline_response'],
                request=dict(direction='tail', projection='projected', limit=100), meta=meta,
                agentFields=sorted(fields), agentCapabilities=dict(wire=flags, sdk=flags.copy()),
                agentModes=dict(wire=dict(currentModeId=None, availableModes=[]),
                                sdk=dict(currentModeId=None, availableModes=[])),
                agentDefaults=dict(wire=defaults, sdk=deepcopy(defaults)),
                agentStatus='idle', entries=entries)


def _reopen(history, node, modern):
    """Allow only the changes observed across a clean restart of this peer."""
    page = deepcopy(history)
    if node and modern:
        page['agentStatus'] = 'closed'
        page['agentFields'].remove('activeTurn')
        page['agentFields'].remove('usageScopeKey')
        for flags in page['agentCapabilities'].values():
            del flags['supportsAppendSystemPrompt'], flags['supportsSessionListing']
            flags.update(supportsStreaming=False, supportsReasoningStream=False,
                         supportsDynamicModes=False, supportsRewindConversation=False)
    else:
        meta = page['meta']
        meta['epoch'] = meta['startCursor']['epoch'] = meta['endCursor']['epoch'] = '$newEpoch'
        if node:
            first = page['entries'][0]['item']
            first.pop('clientMessageId')
            first['messageId'] = '$piEntry'
            for entry in page['entries']:
                entry['timestamp'] = '$newTime'
                entry.pop('turnId')
                entry.pop('turnMetrics', None)
    page['restoredStatus'] = page['agentStatus']
    return page


def check_message_peer(version, side, rows):
    """Advance Pi's command log separately from wire admissions, across both boots."""
    node, modern = side == 'node', version == '0.21.0'
    receipts = iter(rows)
    commands = []
    features = dict(agentMessageProvenance=True, agentMessageBatching=True, agentActiveTurnBehaviors=True,
                    nonAgentMessageQueue=True)
    if modern:
        features['agentMessageQueue'] = True
    # Rust also advertises queue management to the old client, which omits it.
    wire = features if node else dict(features, agentMessageQueue=True)

    def check(step, **expected):
        row = next(receipts)
        if row['step'] != step or catalog.digest(row[side]) != catalog.digest(expected):
            raise ValueError(f'changed {version} {side} message receipt at {step}')
        return row[side]

    def send(step, behavior=None):
        request = dict(messageId='rp13l-' + step, text='hold')
        if step not in ('hold', 'resume'):
            request.update(text='message-' + step, sourceAgentId='$sender')
        if behavior:
            request['activeTurnBehavior'] = behavior
        if step == 'foreign':
            request['sourceAgentServerId'] = 'offline-source'
        exchange = _exchange(step, request, side, modern)
        if step == 'queue':
            exchange['commands'] = commands
        return check(step, **exchange)['request']

    def deliver(command, *batch):
        parts = []
        for request in batch:
            text = request['text']
            parts.append(text)
            if 'sourceAgentId' in request:
                origin = f'source-agent-id="{request["sourceAgentId"]}"'
                if 'sourceAgentServerId' in request:
                    origin += f' source-server-id="{request["sourceAgentServerId"]}"'
                elif not node or boot == 1:
                    origin += ' source-agent-title="rp13l-source"'
                parts.append(f'<paseo-message kind="agent-message" message-id="{request["messageId"]}" '
                             f'{origin} length="{len(text)}"/>')
        commands.append(dict(command=command, message='\n\n'.join(parts)))

    boot = 1
    check('connect', wire=wire, sdk=features)
    hold = send('hold')
    deliver('prompt', hold)
    check('active', source='idle', destination='running', commands=commands)
    queue = send('queue', 'queue')
    steer = send('steer', 'steer')
    pending = [queue, steer]
    if node:
        deliver('steer', *pending)
        pending.clear()
    check('before-interrupt', destination='running', commands=commands)
    interrupt = send('interrupt', 'interrupt')
    deliver('abort')
    deliver('prompt', *pending, interrupt)
    check('after-interrupt', destination='idle', commands=commands)
    for step, request in [('retry', queue), ('conflict', dict(queue, text='message-conflict'))]:
        check(step, commands=commands, **_exchange(step, request, side, modern))
    foreign = send('foreign', 'queue')
    sent = [hold, queue, steer, interrupt]
    if node:
        deliver('prompt', foreign)
        sent.append(foreign)
    history = check('history', commands=commands, **_history(sent, node, modern))

    boot = 2
    check('reconnect', wire=wire, sdk=features)
    check('reopen', **_reopen(history, node, modern))
    deliver('prompt', send('resume'))
    check('resumed', source='closed' if node else 'idle', destination='running', commands=commands)
    pending = [send('default')]
    if node and modern:
        deliver('steer', *pending)
        pending.clear()
    check('before-release', destination='running', commands=commands)
    release = send('release', 'interrupt')
    deliver('abort')
    deliver('prompt', *pending, release)
    check('after-release', destination='idle', commands=commands)
