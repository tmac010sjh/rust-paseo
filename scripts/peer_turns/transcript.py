"""Strict JSONL transcript for the offline benchmark peer (rp-6h-peer-turns)."""
import json


PAYLOAD_BYTES = 128
REPLIES = {
    'get_commands': {'commands': []},
    'get_available_models': {'models': []},
    'get_session_stats': {'tokens': {'input': 0, 'output': 0, 'total': 0}, 'cost': 0},
    'abort': {},
}
END = {'type': 'agent_end', 'willRetry': False,
       'messages': [{'role': 'assistant', 'stopReason': 'aborted'}]}
SETTLED = {'type': 'agent_settled'}


def check(condition, reason):
    if not condition:
        raise AssertionError(reason)


def same(actual, expected):
    # JSON booleans must not pass as integer counters (or vice versa).
    return json.dumps(actual, sort_keys=True) == json.dumps(expected, sort_keys=True)


class Transcript:
    def __init__(self, child, agent, session, identity, prefix):
        self.child = child
        self.agent = agent
        self.session = session
        self.identity = identity
        self.prefix = prefix
        self.sent = self.replies = self.settled = self.emitted = 0
        self.streaming = False  # Expected get_state at the current input position.
        self.allow_delta = False  # Output side, independent of queued aborts.
        self.in_message = False

    def data(self, action):
        if action in ('stream', 'prompt'):
            if action == 'stream':
                self.streaming = True
            return {'agentInvoked': action == 'stream'}
        if action == 'abort':
            self.streaming = False
        if action == 'get_state':
            return {'sessionId': self.identity, 'sessionFile': str(self.session),
                    'model': None, 'thinkingLevel': 'off', 'messageCount': 0,
                    'isStreaming': self.streaming, 'isCompacting': False,
                    'autoCompactionEnabled': False}
        return REPLIES[action]

    async def batch(self, *actions, eof=False):
        # Write the entire batch before consuming ANY replies, even across abort.
        lines, expected = [], []
        for action in actions:
            self.sent += 1
            key = f'{self.prefix}-{self.sent}'
            kind = 'prompt' if action in ('stream', 'reopen') else action
            request = {'id': key, 'type': kind}
            if kind == 'prompt':
                request['message'] = (f'plain:{key}' if action == 'prompt'
                                      else f'bench-stream:{self.agent}')
            lines.append(json.dumps(request) + '\n')
            if action == 'reopen':  # One stream per process: exit 1, no reply.
                continue
            expected.append({'type': 'response', 'id': key, 'command': kind,
                             'success': True, 'data': self.data(action)})
            if action == 'abort':
                expected.extend((END, SETTLED))
        self.child.stdin.write(''.join(lines).encode())
        await self.child.stdin.drain()
        if eof:
            self.child.stdin.close()
            await self.child.stdin.wait_closed()
        for frame in expected:
            await self.expect(frame)
        if eof:
            await self.expect(None)

    async def read(self):
        line = await self.child.stdout.readline()
        if not line:
            return None
        check(line.endswith(b'\n'), 'truncated JSONL frame')
        frame = json.loads(line)
        check(isinstance(frame, dict) and 'type' in frame, 'invalid RPC frame')
        return frame

    def chunk(self, frame):
        check(self.allow_delta and frame is not None, 'unexpected stream output or EOF')
        seq = self.emitted + 1
        if not self.in_message:
            expected = {'type': 'message_start', 'message': {
                'role': 'assistant', 'content': [], 'responseId': f'bench-{self.agent}-{seq}'}}
        else:
            expected = {'type': 'message_update', 'assistantMessageEvent': {
                'type': 'text_delta', 'contentIndex': 0, 'delta': {
                    'agent': self.agent, 'seq': seq, 'payload': 'x' * PAYLOAD_BYTES}}}
            event = frame['assistantMessageEvent']
            event['delta'] = json.loads(event['delta'])
        check(same(frame, expected), f'wrong stream identity or frame at seq={seq}')
        if self.in_message:
            self.emitted = seq
        self.in_message = not self.in_message

    async def start(self, minimum):
        await self.expect({'type': 'agent_start'})
        self.allow_delta = minimum > 0
        while self.emitted < minimum:
            self.chunk(await self.read())
        if minimum:
            # Stop reading at the next message_start. Its matching update must
            # survive the next request batch, even if stdin is half-closed.
            self.chunk(await self.read())

    async def expect(self, expected):
        frame = await self.read()
        # The producer locks individual writes, not start/update pairs. Regular
        # RPC replies may fall between them, but abort joins the producer first.
        while frame and frame['type'] in ('message_start', 'message_update'):
            self.chunk(frame)
            frame = await self.read()
        if expected is None:
            check(frame is None and not self.in_message, 'unexpected tail or incomplete message')
            return
        label = expected.get('id', expected['type'])
        check(same(frame, expected), f'missing or mismatched {label}')
        if expected['type'] == 'response':
            self.replies += 1
            if expected['command'] == 'abort':
                check(not self.in_message, 'abort split a message')
                self.allow_delta = False
        elif expected == SETTLED:
            self.settled += 1
