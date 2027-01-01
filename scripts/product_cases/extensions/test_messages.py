"""Live queue and steering evidence, including the offline Pi process boundary."""
from copy import deepcopy
import base64
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

from scripts.artifact_pin.pin import pinned_cli
from scripts.product_cases.extensions import evidence, ledger, messages, profiles, review, test_recount


class MessagePeer(unittest.TestCase):
    def test_pi_reopens_the_delivered_messages_with_the_same_session(self):
        with tempfile.TemporaryDirectory(prefix='rp13l-reopen-') as tmp:
            root = Path(tmp)
            home, folder = root / '.paseo', root / 'empty'
            home.mkdir()
            folder.mkdir()
            peer = folder / 'pi'
            shutil.copyfile(Path(__file__).with_name('message_peer.py'), peer)
            peer.chmod(0o500)
            (root / 'sender.sha256').write_text(hashlib.sha256(b'fixture').hexdigest())

            def run(path, steps):
                args = [] if path is None else ['--session', path]
                frames = [dict(id=i, type=kind, message=text) for i, (kind, text) in enumerate(steps)]
                result = subprocess.run([peer, *args], cwd=root, timeout=5,
                                        env=dict(HOME=tmp, PASEO_HOME=str(home), PATH=str(folder), TMPDIR=tmp),
                                        input=''.join(json.dumps(f) + '\n' for f in frames), text=True,
                                        capture_output=True, umask=0o077, check=True)
                replies = [json.loads(s) for s in result.stdout.splitlines()]
                return [r['data'] for r in replies if r.get('command') == 'get_state']

            state = ('get_state', '')
            hold = ('prompt', 'hold')
            abort = ('abort', '')
            steer = ('message-steer\n\n<paseo-message kind="agent-message" message-id="rp13l-steer" '
                     'source-agent-id="fixture" source-agent-title="rp13l-source" length="13"/>')
            reserved = home / 'reserved.jsonl'
            reserved.touch(mode=0o600)
            for supplied in (None, reserved):
                with self.subTest(explicit=supplied is not None):
                    initial, sent = run(supplied, [state, hold, ('steer', steer), abort, state])
                    self.assertIn('sessionFile', initial)
                    path = Path(initial['sessionFile'])
                    self.assertTrue(path.is_absolute() and path.resolve().is_relative_to(root))
                    if supplied is not None:
                        self.assertEqual(path, supplied)
                    self.assertEqual(path.stat().st_mode & 0o077, 0)
                    reopened, appended = run(path, [state, hold, abort, state])
                    self.assertEqual(reopened, sent)
                    states = [initial, sent, reopened, appended]
                    self.assertEqual([s['messageCount'] for s in states], [0, 2, 2, 3])
                    header, *entries = [json.loads(s) for s in path.read_text().splitlines()]
                    self.assertEqual(header['type'], 'session')
                    self.assertEqual(header['version'], 3)
                    self.assertEqual(header['cwd'], tmp)
                    self.assertTrue(all(s['sessionId'] == header['id'] and s['sessionFile'] == str(path)
                                        for s in states))
                    ids = [e['id'] for e in entries]
                    self.assertEqual(len(set(ids)), 3)
                    self.assertEqual([e['parentId'] for e in entries], [None, *ids[:-1]])
                    self.assertEqual([e['type'] for e in entries], ['message'] * 3)
                    self.assertEqual([e['message']['role'] for e in entries], ['user'] * 3)
                    self.assertEqual([e['message']['content'] for e in entries], ['hold', steer, 'hold'])

    def test_history_capture_replays_persisted_inputs_without_sending_a_turn(self):
        with tempfile.TemporaryDirectory(prefix='rp13l-capture-') as tmp:
            root = Path(tmp)
            home, folder = root / '.paseo', root / 'empty'
            home.mkdir()
            folder.mkdir()
            peer = folder / 'pi'
            shutil.copyfile(Path(__file__).with_name('message_peer.py'), peer)
            peer.chmod(0o500)
            path = home / 'saved.jsonl'
            env = dict(HOME=tmp, PASEO_HOME=str(home), PATH=str(folder), TMPDIR=tmp)

            def run(*requests):
                return subprocess.run([peer, '--session', path], cwd=root, env=env, timeout=5, umask=0o077,
                                      input=''.join(json.dumps(req) + '\n' for req in requests),
                                      text=True, capture_output=True)

            def capture(**params):
                payload = base64.urlsafe_b64encode(json.dumps(params).encode()).decode().rstrip('=')
                return dict(id='rpc', type='prompt', message='/paseo_capture_entries ' + payload)

            hold = dict(type='prompt', message='hold')
            abort = dict(type='abort')
            self.assertEqual(run(hold, abort, hold, abort).returncode, 0)
            original = path.read_bytes()
            commands = (root / 'commands').read_bytes()
            _, first, last = [json.loads(line) for line in original.splitlines()]
            key = '15d2218f-e864-4f21-b37a-dad93ca33a30'
            request = capture(requestId=key, reason='history')
            result = run(request)
            self.assertEqual(result.returncode, 0)
            event, reply = map(json.loads, result.stdout.splitlines())
            self.assertEqual((event['type'], event['method']), ('extension_ui_request', 'notify'))
            prefix, payload = event['message'].split(' ', 1)
            self.assertEqual(prefix, 'PASEO_ENTRY_CAPTURE')
            self.assertEqual(json.loads(payload), dict(requestId=key, reason='command', treeEntries=[
                dict(id=first['id'], parentId=None, text='hold'),
                dict(id=last['id'], parentId=first['id'], text='hold')]))
            self.assertEqual(reply, dict(type='response', command='prompt', id='rpc', success=True,
                                         data=dict(disposition='handled')))
            for bad in (capture(reason='history'), capture(requestId=key, reason='rewind'),
                        capture(requestId='invalid', reason='history'), dict(request, message=request['message']+'!')):
                self.assertNotEqual(run(bad).returncode, 0)
            self.assertEqual(original, path.read_bytes())
            self.assertEqual(commands, (root / 'commands').read_bytes())

    def test_provider_records_ordered_batch_with_verified_sender_only(self):
        with tempfile.TemporaryDirectory(prefix='rp13l-peer-') as tmp:
            root = Path(tmp)
            home, folder = root / '.paseo', root / 'empty'
            home.mkdir()
            folder.mkdir()
            peer = folder / 'pi'
            shutil.copyfile(Path(__file__).with_name('message_peer.py'), peer)
            peer.chmod(0o500)
            (root / 'sender.sha256').write_text(hashlib.sha256(b'fixture').hexdigest())

            def exchange(text, *, hold=True):
                steps = [('steer', text), ('abort', ''), ('abort', '')]
                if hold:
                    steps.insert(0, ('prompt', 'hold'))
                frames = [dict(id=i, type=cmd, message=msg) for i, (cmd, msg) in enumerate(steps)]
                return subprocess.run([peer, '--session', home / 'session'], cwd=root, timeout=5,
                                      env=dict(HOME=tmp, PASEO_HOME=str(home), PATH=str(folder), TMPDIR=tmp),
                                      input=''.join(json.dumps(f) + '\n' for f in frames), text=True,
                                      capture_output=True, umask=0o077)

            log = root / 'commands'
            batch = '\n\n'.join(f'message-{step}\n\n<paseo-message kind="agent-message" message-id="rp13l-{step}" '
                                'source-agent-id="fixture" source-agent-title="rp13l-source" length="13"/>'
                                for step in ('queue', 'steer'))
            result = exchange(batch)
            self.assertEqual(result.returncode, 0)
            # Pi settles the held turn before acknowledging abort. A second abort is idle.
            self.assertEqual([json.loads(s) for s in result.stdout.splitlines()], [
                dict(type='response', id=0, command='prompt', success=True, data=dict(agentInvoked=True)),
                dict(type='response', id=1, command='steer', success=True, data=dict(agentInvoked=True)),
                dict(type='agent_end', willRetry=False, messages=[]),
                dict(type='agent_settled'),
                dict(type='response', id=2, command='abort', success=True, data={}),
                dict(type='response', id=3, command='abort', success=True, data={}),
            ])
            self.assertEqual([json.loads(s) for s in log.read_text().splitlines()],
                             [dict(command='prompt', message='hold'),
                              dict(command='steer', message=batch.replace('fixture', '$sender')),
                              dict(command='abort', message='')])
            # Same directory, session and authenticated sender, but a different Pi process.
            previous = log.read_bytes()
            with self.subTest(change='inactive process'):
                self.assertNotEqual(exchange(batch, hold=False).returncode, 0)
                self.assertEqual(log.read_bytes(), previous)
            for changed in (batch.replace('fixture', 'other', 1), 'message-queue',
                            batch.replace(' source-agent-id="fixture"', '', 1),
                            batch.replace('rp13l-queue', 'rp13l-steer', 1),
                            batch.replace('rp13l-source', 'wrong-title', 1),
                            batch.replace('length="13"', 'length="14"', 1),
                            batch.replace('/>', ' unexpected="extra"/>', 1)):
                log.unlink()
                with self.subTest(changed=changed):
                    self.assertNotEqual(exchange(changed).returncode, 0)
                    self.assertEqual(json.loads(log.read_text()), dict(command='prompt', message='hold'))


class MessageReview(unittest.TestCase):
    def test_interrupted_turn_drift_locates_both_pages_without_peer_data(self):
        version = profiles.VERSION
        rows = messages.expected_rows(version)
        pages = [row for row in rows if row['step'] in ('history', 'reopen')]
        for page in pages:
            del page['node']['entries'][2]['turnMetrics']
            page['differences'] = evidence.delta(page['node'], page['rust'])
        with self.assertRaises(ValueError):
            test_recount.recount_messages(version, rows)
        pages[1]['node']['entries'][2]['untrusted-key'] = 'untrusted-value'
        with self.assertRaises(ValueError) as error:
            messages.review(version, rows)
        detail = str(error.exception)
        for page in pages:
            self.assertIn(page['case_id'], detail)
        self.assertEqual(detail.count('node.entries[2].turnMetrics'), 2)
        self.assertNotIn('untrusted', detail)


@unittest.skipUnless(os.environ.get('RP13L_TEST_CLI'), 'requires staged CLI')
class ActiveMessages(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.samples = {}
        with pinned_cli(os.environ['RP13L_TEST_CLI']) as cli:
            for version in review.VERSIONS:
                legacy = version == profiles.LEGACY_VERSION
                folder = profiles.CATALOG / 'legacy' if legacy else profiles.CATALOG
                oracle, _ = profiles.verify_sources(profiles.read(folder / 'snapshot.json'), legacy=legacy)
                profile = dict(oracle=oracle, runtime=profiles.runtime_base(oracle[1]))
                cls.samples[version] = messages.execute(version, profile, cli.path)

    @staticmethod
    def matching_steps(version):
        common = {'hold', 'active', 'resume'}
        return common | {'connect', 'reconnect'} if version == '0.21.0' else common

    def test_steer_and_interrupt_keep_separate_delivery_evidence(self):
        for version, rows in self.samples.items():
            with self.subTest(version=version):
                result = messages.review(version, rows)
                ledger.verify(ledger.execution(messages.expected_rows(version)), ledger.execution(rows))
                self.assertIs(result['witness'], False)
                self.assertEqual([r['boot'] for r in rows], [1] * 12 + [2] * 8)
                same = self.matching_steps(version)
                self.assertEqual(result['different'], [row['case_id'] for row in rows if row['step'] not in same])
                self.assertEqual([row['differences'] for row in rows[3:8]],
                                 [['output', 'reply'], ['output', 'reply'], ['commands'],
                                  ['output', 'reply'], ['commands']])
                for side, commands in [('node', ['prompt', 'steer', 'abort', 'prompt']),
                                       ('rust', ['prompt', 'abort', 'prompt'])]:
                    self.assertEqual([c['command'] for c in rows[7][side]['commands']], commands)

    def test_independent_recount_on_live_receipts(self):
        for version, rows in self.samples.items():
            same = self.matching_steps(version)
            self.assertEqual(test_recount.recount_messages(version, rows),
                             [row['case_id'] for row in rows if row['step'] not in same])
            for change, altered in test_recount.changed_message_receipts(rows):
                with self.subTest(version=version, change=change), self.assertRaises(ValueError):
                    test_recount.recount_messages(version, altered)

    def test_replay_provenance_history_and_omitted_behavior(self):
        for version, rows in self.samples.items():
            legacy = version == '0.18.2'
            for side in ('node', 'rust'):
                with self.subTest(version=version, side=side):
                    data = {r['step']: r[side] for r in rows}
                    self.assertEqual(data['retry']['request'], data['queue']['request'])
                    self.assertIs(data['retry']['reply']['accepted'], True)
                    self.assertIs(data['conflict']['reply']['accepted'], False)
                    for step in ('retry', 'conflict'):
                        self.assertEqual(data[step]['commands'], data['after-interrupt']['commands'])
                    node = side == 'node'
                    if node:
                        self.assertIs(data['foreign']['reply']['accepted'], True)
                    else:
                        self.assertEqual(data['foreign']['output']['code'], 'permission_denied')
                    for step in ('history', 'reopen'):
                        page = data[step]
                        self.assertIsNone(page['meta']['error'])
                        self.assertEqual(len(page['entries']), 5 if node else 4)
                        if node:
                            sender = page['entries'][-1]['item']['agentMessage']['sender']
                            self.assertEqual(sender, dict(id='$sender', serverId='offline-source'))
                    reopened = data['reopen']['entries'][0]['item']
                    self.assertEqual(reopened['messageId'], '$piEntry' if node and legacy else 'rp13l-hold')
                    self.assertNotIn('activeTurnBehavior', data['default']['request'])
                    steer = node and not legacy
                    self.assertEqual(data['default']['reply']['activeTurnBehavior'], 'steer' if steer else 'queue')
                    resumed = len(data['resumed']['commands'])
                    batch = data['after-release']['commands'][resumed:]
                    self.assertEqual([c['command'] for c in batch],
                                     ['steer', 'abort', 'prompt'] if steer else ['abort', 'prompt'])
                    delivered = ''.join(c['message'] for c in batch)
                    self.assertEqual(delivered.count(' source-agent-title='), 0 if node else 2)
                    self.assertLess(delivered.index('message-default'), delivered.index('message-release'))

    def assert_rejected(self, version, change, rows):
        for row in rows:
            row['differences'] = evidence.delta(row['node'], row['rust'])
        for check in (messages.review, test_recount.recount_messages):
            with self.subTest(version=version, change=change, check=check.__name__), self.assertRaises(ValueError):
                check(version, rows)

    def test_queue_declarations_on_each_message_connection(self):
        for version, original in self.samples.items():
            legacy = version == '0.18.2'
            for step in ('connect', 'reconnect'):
                for change in ('three-flags-only', 'drop-wire', 'number', 'extra', 'disabled', 'sdk-queue'):
                    rows = deepcopy(original)
                    row = next(r for r in rows if r['step'] == step)
                    if change == 'three-flags-only':
                        for side in ('node', 'rust'):
                            for flags in row[side].values():
                                flags.pop('agentMessageQueue', None)
                                flags.pop('nonAgentMessageQueue', None)
                    elif change == 'drop-wire':
                        row['rust']['wire'].pop('agentMessageQueue', None)
                    elif change == 'number':
                        row['node']['sdk']['nonAgentMessageQueue'] = 1
                    elif change == 'extra':
                        row['rust']['wire']['agentMessageUnexpected'] = True
                    elif change == 'disabled':
                        for side in ('node', 'rust'):
                            for layer in ('wire', 'sdk'):
                                row[side][layer]['nonAgentMessageQueue'] = False
                    elif legacy:
                        row['rust']['sdk']['agentMessageQueue'] = True
                    else:
                        row['rust']['sdk'].pop('agentMessageQueue', None)
                    self.assert_rejected(version, step + '-' + change, rows)
                observed = next(r for r in original if r['step'] == step)
                with self.subTest(version=version, step=step):
                    self.assertEqual(observed['differences'], ['wire'] if legacy else [])
                    for side in ('node', 'rust'):
                        for layer in ('wire', 'sdk'):
                            flags = observed[side][layer]
                            self.assertIs(flags.get('nonAgentMessageQueue'), True)
                            if legacy and (side == 'node' or layer == 'sdk'):
                                self.assertNotIn('agentMessageQueue', flags)
                            else:
                                self.assertIs(flags.get('agentMessageQueue'), True)

    def test_timeline_requires_the_actual_agent_capabilities(self):
        for version, original in self.samples.items():
            for step in ('history', 'reopen'):
                rows = deepcopy(original)
                page = next(row for row in rows if row['step'] == step)
                for side in ('node', 'rust'):
                    self.assertIn('capabilities', page[side]['agentFields'])
                    page[side].pop('agentCapabilities', None)
                self.assert_rejected(version, step + '-names-only', rows)
                for change, mutate in (
                        ('missing-sdk', lambda c: c.pop('sdk')),
                        ('new-claim', lambda c: c['wire'].update(supportsUnexpected=True)),
                        ('missing-off', lambda c: c['wire'].pop('supportsRewindFiles')),
                        ('enabled', lambda c: c['sdk'].update(supportsRewindBoth=True)),
                        ('number', lambda c: c['sdk'].update(supportsSessionPersistence=1))):
                    rows = deepcopy(original)
                    page = next(row for row in rows if row['step'] == step)
                    mutate(page['rust']['agentCapabilities'])
                    self.assert_rejected(version, step + '-' + change, rows)

    def test_timeline_requires_mode_values_even_when_field_names_match(self):
        for version, original in self.samples.items():
            for step in ('history', 'reopen'):
                rows = deepcopy(original)
                page = next(row for row in rows if row['step'] == step)
                for side in ('node', 'rust'):
                    self.assertIn('currentModeId', page[side]['agentFields'])
                    self.assertIn('availableModes', page[side]['agentFields'])
                    page[side].pop('agentModes', None)
                self.assert_rejected(version, step + '-modes-missing', rows)
                for change, mutate in (
                        ('missing-wire', lambda m: m.pop('wire')),
                        ('omitted-null', lambda m: m['sdk'].pop('currentModeId')),
                        ('new-mode', lambda m: m['wire']['availableModes'].append(dict(id='plan', label='Plan'))),
                        ('wrong-type', lambda m: m['sdk'].update(availableModes=False)),
                        ('new-default', lambda m: m['wire'].update(currentModeId='plan'))):
                    rows = deepcopy(original)
                    page = next(row for row in rows if row['step'] == step)
                    mutate(page['rust']['agentModes'])
                    if change == 'new-default':
                        mutate(page['node']['agentModes'])
                    self.assert_rejected(version, step + '-' + change, rows)

    def test_timeline_requires_configured_and_runtime_defaults(self):
        for version, original in self.samples.items():
            for step in ('history', 'reopen'):
                rows = deepcopy(original)
                page = next(row for row in rows if row['step'] == step)
                for side in ('node', 'rust'):
                    self.assertIn('model', page[side]['agentFields'])
                    self.assertIn('effectiveThinkingOptionId', page[side]['agentFields'])
                    page[side].pop('agentDefaults', None)
                self.assert_rejected(version, step + '-names-only', rows)

    def test_timeline_rejects_default_drift_even_after_recomputing_differences(self):
        for version, original in self.samples.items():
            for step in ('history', 'reopen'):
                for change, side, mutate in (
                        ('missing-layer', 'node', lambda d: d.pop('wire')),
                        ('missing-null', 'node', lambda d: d['sdk'].pop('thinkingOptionId')),
                        ('extra-null', 'rust', lambda d: d['wire'].update(thinkingOptionId=None)),
                        ('wrong-type', 'rust', lambda d: d['sdk'].update(effectiveThinkingOptionId=False)),
                        ('runtime-model', 'node', lambda d: d['wire']['runtimeInfo'].update(model='offline/other')),
                        ('runtime-thinking', 'node', lambda d: d['sdk']['runtimeInfo'].update(thinkingOptionId='high'))):
                    rows = deepcopy(original)
                    page = next(row for row in rows if row['step'] == step)
                    mutate(page[side]['agentDefaults'])
                    self.assert_rejected(version, step + '-' + change, rows)
                rows = deepcopy(original)
                page = next(row for row in rows if row['step'] == step)
                for side in ('node', 'rust'):
                    for layer in ('wire', 'sdk'):
                        page[side]['agentDefaults'][layer]['model'] = 'offline/rp13l'
                self.assert_rejected(version, step + '-same-default', rows)

    def test_timeline_drift_reports_only_known_fields_and_peer(self):
        for version, original in self.samples.items():
            rows = deepcopy(original)
            page = next(row for row in rows if row['step'] == 'history')
            page['rust']['entries'] = ['untrusted-value']
            page['rust']['untrusted-key'] = True
            page['differences'] = evidence.delta(page['node'], page['rust'])
            with self.subTest(version=version):
                with self.assertRaises(ValueError) as error:
                    messages.review(version, rows)
                self.assertIn(page['case_id'], str(error.exception))
                self.assertIn('rust.entries', str(error.exception))
                self.assertNotIn('untrusted', str(error.exception))

    def test_recomputed_differences_cannot_hide_replay_or_restart_drift(self):
        for version, original in self.samples.items():
            for change in ('retry', 'conflict', 'foreign', 'epoch', 'empty', 'message-id', 'boot',
                           'explicit', 'default', 'title', 'extra-event'):
                rows = deepcopy(original)
                by_step = {r['step']: r for r in rows}
                reopened = by_step['reopen']['node']
                if change == 'retry':
                    by_step['retry']['rust']['commands'].append(dict(command='prompt', message='hold'))
                elif change == 'conflict':
                    by_step['conflict']['node']['reply']['accepted'] = True
                elif change == 'foreign':
                    del reopened['entries'][-1]['item']['agentMessage']['sender']['serverId']
                elif change == 'epoch':
                    reopened['meta']['startCursor']['epoch'] = '$other'
                elif change == 'empty':
                    reopened['entries'] = []
                elif change == 'message-id':
                    reopened['entries'][0]['item']['messageId'] = '$other'
                elif change == 'boot':
                    by_step['reconnect']['boot'] = 1
                elif change == 'explicit':
                    by_step['default']['node']['request']['activeTurnBehavior'] = 'queue'
                elif change == 'default':
                    by_step['default']['rust']['reply']['activeTurnBehavior'] = 'steer'
                elif change == 'title':
                    last = by_step['after-release']['rust']['commands'][-1]
                    last['message'] = last['message'].replace(' source-agent-title="rp13l-source"', '')
                else:
                    reopened['sequence'].append('sdk:fetch_agent_timeline_response')
                self.assert_rejected(version, change, rows)

    def test_recomputed_differences_cannot_hide_lost_or_forged_delivery(self):
        for version, other in zip(review.VERSIONS, reversed(review.VERSIONS)):
            messages.review(version, self.samples[version])
            for change in ('missing', 'version', 'step-order', 'event-order', 'receipt-only', 'steer-as-queue',
                           'accepted-number', 'forged-output', 'missing-member', 'batch-order', 'missing-abort',
                           'wrong-sender', 'late-prompt', 'extra-field'):
                rows = deepcopy(self.samples[version])
                by_step = {r['step']: r for r in rows}
                steer = by_step['steer']
                final = by_step['after-interrupt']['rust']['commands']
                if change == 'missing':
                    rows.pop()
                elif change == 'version':
                    rows[0] = deepcopy(self.samples[other][0])
                elif change == 'step-order':
                    rows[3], rows[4] = rows[4], rows[3]
                elif change == 'event-order':
                    steer['node']['sequence'].reverse()
                elif change == 'receipt-only':
                    del by_step['before-interrupt']['node']['commands']
                elif change == 'steer-as-queue':
                    steer['node']['reply']['activeTurnBehavior'] = 'queue'
                elif change == 'accepted-number':
                    steer['rust']['reply']['accepted'] = 1
                elif change == 'forged-output':
                    steer['rust']['output'] = steer['node']['output']
                elif change in ('missing-member', 'batch-order'):
                    parts = final[-1]['message'].split('\n\n')
                    first = parts[2:4] if change == 'missing-member' else parts[2:4] + parts[:2]
                    final[-1]['message'] = '\n\n'.join(first + parts[4:])
                elif change == 'missing-abort':
                    final.pop(1)
                elif change == 'wrong-sender':
                    final[-1]['message'] = final[-1]['message'].replace('$sender', '$target', 1)
                elif change == 'late-prompt':
                    final.append(final[-1])
                else:
                    steer['node']['reply']['unexpected'] = None
                self.assert_rejected(version, change, rows)
