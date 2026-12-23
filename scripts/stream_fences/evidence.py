"""RP-7K: independent checks of the source, canonical log and original reader."""
from contextlib import contextmanager
import json


class Mismatch(Exception):
    """Only fixed check names, never values from the stream."""


def require(condition, code):
    if not condition:
        raise Mismatch(code)


def stopped_seq(state, index, pid, length):
    """The periodic emitting sample is not a stop acknowledgement."""
    require(isinstance(state, dict) and 'error_code' in state, 'invalid_peer_state')
    phase, emitted = state.get('phase'), state.get('emitted')
    require(type(state.get('agent')) is int and state['agent'] == index
            and type(state.get('pid')) is int and state['pid'] == pid
            and type(emitted) is int and 0 <= emitted <= length
            and state['error_code'] is None, 'invalid_peer_state')
    if phase in ('waiting', 'emitting'):
        require(state.get('thread_alive') is True, 'inactive_peer')
        return None
    require(phase == 'stopped' and state.get('thread_alive') is False
            and emitted == length, 'wrong_peer_stop')
    return emitted


class Evidence:
    def __init__(self, index, agent_id, length, marker, integrity):
        self.index, self.agent_id = index, agent_id
        self.length, self.marker = length, marker
        self.integrity = integrity
        self.epoch = self.turn = self.subscription = None
        self.received_marker = self.completed = False
        self.report = {'agent': index, 'phase': 'subscribe', 'stages': {},
                       'first_divergence': None, 'first_by_layer': {}}

    def _remember(self, stage, layer, seq, delta, **extra):
        first = self.report['first_by_layer'].setdefault(layer, {
            'stage': stage, 'layer': layer, 'first_seq': seq, 'delta': delta, **extra,
        })
        if self.report['first_divergence'] is None:
            self.report['first_divergence'] = first

    @contextmanager
    def checking(self, layer, seq=None):
        """Record the expected position, never a value from a rejected row."""
        try:
            yield
        except (Mismatch, AttributeError, KeyError, TypeError, ValueError, OSError) as exc:
            code = str(exc) if isinstance(exc, Mismatch) else 'invalid_evidence'
            self._remember(self.report['phase'], layer, seq, None, error=code)
            raise Mismatch(code) from None

    @property
    def count(self):
        return self.integrity.stats.counts[self.index]

    def _row(self, row, seq, *, live=False):
        """seq is a business sequence; the prompt is at business offset zero."""
        require(row.get('turnId') == self.turn and row.get('provider') == 'pi',
                'wrong_turn_or_provider')
        item = row['item']
        if seq == 0:
            require(item.get('type') == 'user_message'
                    and item.get('text') == f'bench-stream:{self.index}', 'wrong_prompt')
            return
        require(item.get('type') == 'assistant_message' and seq <= self.length,
                'unexpected_item')
        try:
            data = json.loads(item['text'])
        except (ValueError, TypeError, KeyError):
            raise Mismatch('invalid_delta') from None
        require(isinstance(data, dict) and type(data.get('agent')) is int
                and type(data.get('seq')) is int and data['agent'] == self.index
                and data['seq'] == seq and item.get('messageId') == f'bench-{self.index}-{seq}'
                and data.get('payload') == 'x' * self.integrity.config.payload_bytes,
                'wrong_business_row')
        expected = {'agent', 'seq', 'payload'}
        if seq == self.length:
            expected.add('fence')
            require(data.get('fence') == self.marker, 'missing_or_wrong_fence')
        require(data.keys() == expected, 'unexpected_delta_fields')
        if live:
            self.integrity.observe(self.index, data)
            require(not self.integrity.failures[self.index], 'subscription_integrity')

    def canonical(self, page):
        """Require a complete canonical prefix, not a projected or clipped tail."""
        rows, epoch = page['entries'], page['epoch']
        head = page['window']['maxSeq']
        require(page['agentId'] == self.agent_id and page['direction'] == 'tail'
                and page['projection'] == 'canonical' and isinstance(epoch, str) and epoch
                and all(page[key] is False for key in
                        ('reset', 'staleCursor', 'gap', 'hasOlder', 'hasNewer')),
                'invalid_timeline_context')
        require(type(head) is int and 1 <= head == len(rows) <= self.length + 1
                and page['startCursor'] == {'epoch': epoch, 'seq': 1}
                and page['endCursor'] == {'epoch': epoch, 'seq': head}, 'invalid_head')
        if self.epoch is None:
            turn = rows[0].get('turnId')
            require(head == 1 and isinstance(turn, str) and turn, 'invalid_initial_timeline')
            self.epoch, self.turn = epoch, turn
        require(epoch == self.epoch, 'timeline_epoch_changed')
        for seq, row in enumerate(rows):
            with self.checking('peer_to_durable', seq):
                require(type(row['seqStart']) is int and type(row['seqEnd']) is int
                        and row['seqStart'] == row['seqEnd'] == seq + 1, 'wrong_timeline_sequence')
                self._row(row, seq)
        return head

    def verify_log(self, path, page):
        """Only inspect the file after the canonical reader sees the final fence."""
        rows = page['entries']
        require(len(rows) == self.length + 1, 'incomplete_timeline')
        with path.open() as timeline:
            for seq, entry in enumerate(rows):
                with self.checking('peer_to_durable', seq):
                    line = timeline.readline()
                    require(line.endswith('\n'), 'incomplete_log')
                    row = json.loads(line)
                    require(type(row['seq']) is int and row['seq'] == seq + 1
                            and row['item'] == entry['item'], 'log_mismatch')
                    self._row(row, seq)
            require(not timeline.readline(), 'extra_log_row')

    def receive(self, payload):
        """Called synchronously by the WS demux, never by a history reader."""
        with self.checking('durable_to_client', self.count + 1):
            self._receive(payload)

    def _receive(self, payload):
        require(self.subscription and payload.get('subscriptionId') == self.subscription
                and payload.get('agentId') == self.agent_id, 'wrong_subscription')
        event = payload['event']
        require(not self.completed, 'event_after_completion')
        if event.get('type') == 'turn_completed':
            require(event.get('provider') == 'pi' and event.get('turnId') == self.turn
                    and self.received_marker, 'premature_or_wrong_completion')
            self.completed = True
            return
        seq = self.count + 1
        require(event.get('type') == 'timeline' and payload.get('epoch') == self.epoch
                and type(payload.get('seq')) is int and payload['seq'] == seq + 1,
                'wrong_live_timeline')
        self._row(event, seq, live=True)
        self.received_marker = seq == self.length

    def record(self, stage, peer, head):
        """Keep transient lag as evidence, not as a verdict of loss."""
        durable, count = head - 1, self.count
        last = self.integrity.last.get(self.index)
        sample = {
            'peer_seq': peer, 'durable_head': head, 'durable_seq': durable,
            'durable_fence': durable == self.length, 'client_events': count,
            'client_last_seq': last, 'client_fence': self.received_marker,
            'turn_completed': self.completed,
        }
        self.report['stages'][stage] = sample
        for layer, upstream, downstream in (
                ('peer_to_durable', peer, durable), ('durable_to_client', durable, count)):
            delta = upstream - downstream
            sample[layer] = delta
            if delta:
                self._remember(stage, layer, min(upstream, downstream) + 1, delta)
        require(peer == self.length and 0 <= durable <= peer and count == (last or 0)
                and not self.integrity.failures[self.index], 'invalid_counts')
        if stage != 'input_stopped':
            require(durable == peer, 'write_not_complete')
        if stage == 'subscription_drained':
            require(count == peer and self.received_marker and self.completed,
                    'subscription_not_drained')
