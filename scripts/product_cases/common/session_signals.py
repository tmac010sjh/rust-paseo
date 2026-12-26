"""Session traffic that cannot be reduced to one requestId per RPC."""
import json
from oracle import CATALOG, LEGACY_VERSION, VERSION

INBOUND = {
    'sendHeartbeat': 'client_heartbeat', 'abortRequest': 'abort_request',
    'audioPlayed': 'audio_played', 'cancelDictationStream': 'dictation_stream_cancel',
    'finishDictationStream': 'dictation_stream_finish', 'sendDictationStreamChunk': 'dictation_stream_chunk',
    'respondToPermission': 'agent_permission_response', 'respondToPermissionAndWait': 'agent_permission_response',
    'sendBrowserAutomationExecuteResponse': 'browser.automation.execute.response',
}


def declarations(method, params):
    request = dict(type=INBOUND[method], **params)
    if method == 'sendHeartbeat':
        request.setdefault('focusedTerminalId', None)
    reply = None
    result = 'void'
    if method in ('sendDictationStreamChunk', 'finishDictationStream'):
        reply = {'type': 'dictation_stream_error', 'payload': {
            'dictationId': params['dictationId'], 'error': 'Dictation stream not started', 'retryable': True}}
        if method == 'finishDictationStream':
            result = 'stream-error'
    if request['type'] == 'agent_permission_response':
        detail = ("requireAgent: agentId must be a UUID" if params['agentId'] == 'rp13b-absent'
                  else f"Unknown agent '{params['agentId']}'")
        reply = {'type': 'rpc_error', 'payload': {
            'requestId': params['requestId'], 'requestType': request['type'], 'code': 'handler_error',
            'error': 'Request failed: ' + detail}}
        if method == 'respondToPermissionAndWait':
            result = 'rpc-error'
    return dict(params=params, request=request, reply=reply, result=result)


def specs(legacy):
    src = CATALOG / ('legacy/session-signals.json' if legacy else 'session-signals.json')
    profile = json.loads(src.read_bytes())
    if profile.pop('upstream_version') != (LEGACY_VERSION if legacy else VERSION):
        raise ValueError('wrong one-way session version')
    for domain, steps in profile.items():
        for n, (scenario, method, params) in enumerate(steps, 1):
            signal = declarations(method, params)
            signal['barrier'] = 'rp13b-after-' + scenario
            yield dict(domain=domain, method=method, scenario=scenario, journey='signals-' + domain,
                       step=n, boot=1, negative=signal['reply'] is not None, signal=signal,
                       exchanges=[['ping', 'pong']])


def links(signal):
    yield 'ws:session.in:' + signal['request']['type']
    if signal['reply']:
        yield 'ws:session.out:' + signal['reply']['type']
    yield 'api:client:DaemonClientCore.ping'


def declared_trace(signal):
    request = {'type': 'ping', 'requestId': signal['barrier'], 'clientSentAt': '$sent'}
    pong = {'type': 'pong', 'payload': {'requestId': signal['barrier'], 'clientSentAt': '$sent',
                                        'serverReceivedAt': '$received', 'serverSentAt': '$received'}}
    trace = [{'direction': 'in', 'message': signal['request']}]
    wire = []
    if signal['reply']:
        trace.append({'direction': 'out', 'message': signal['reply']})
        wire.append(signal['reply'])
    trace.extend([{'direction': 'in', 'message': request}, {'direction': 'out', 'message': pong}])
    return {'trace': trace, 'wire': [*wire, pong]}


def check(case, row, digest):
    signal = case['signal']
    proof = row['signal']
    if (not isinstance(proof, dict) or set(proof) != {'result', 'barrier', 'wire_count', 'aligned'}
            or proof['result'] not in ('void', 'rpc-error', 'stream-error', 'other', 'timeout')
            or type(proof['barrier']) is not bool or type(proof['aligned']) is not bool
            or type(proof['wire_count']) is not int or proof['wire_count'] < 0
            or proof['aligned'] and proof['wire_count'] != row['received']):
        raise ValueError('invalid one-way session evidence')
    declared = declared_trace(signal)
    sequence = [entry['direction'] + ':' + entry['message']['type'] for entry in declared['trace']]
    exact = (proof['aligned'] and proof['barrier'] and row['sequence'] == sequence
             and row['trace_sha256'] == digest(declared))
    if row['correlated'] != exact or (row['outcome'] == 'ok') != (proof['result'] == signal['result']):
        raise ValueError('one-way SDK assertion disagrees with session trace')
