"""Execute parser, offline CLI and SDK cases against isolated peers."""
import hashlib
from pathlib import Path
import re
import subprocess
import tempfile

from catalog import digest
from cli_config import cli_config_differences, cli_config_side
from cli_list import cli_list_differences, cli_list_side
from oracle import isolated_env
from sdk import config_value, side, validate_observation
import prompt_file
import restart_inspect
import cli_list
import session_signals
import browser_host
import schedule
import workspace_title
import workspace_watch


def observe(program, case):
    with tempfile.TemporaryDirectory(prefix='rp13b-case-') as tmp:
        home = Path(tmp) / 'home'
        home.mkdir(mode=0o700)
        try:
            proc = subprocess.run([*program, '--home', './home', *case['args']],
                                  cwd=tmp, env=isolated_env(home), stdin=subprocess.DEVNULL,
                                  capture_output=True, timeout=30)
        except subprocess.TimeoutExpired:
            raise RuntimeError(f"timeout: {case['case_id']}") from None
        pristine = (list(Path(tmp).iterdir()) == [home] and not home.is_symlink()
                    and home.is_dir() and not any(home.iterdir()))

    out, err = proc.stdout, proc.stderr
    token = case['expected'].encode()
    if case['assertion'] == 'help':
        valid = proc.returncode == 0 and not err and out.startswith(token)
    elif case['assertion'] == 'version':
        valid = proc.returncode == 0 and not err and out == token
    elif case['assertion'] == 'rejection':
        valid = proc.returncode == 1 and not out and token in err
    else:
        raise ValueError('unknown CLI assertion')
    # No text normalization. Only digests and reviewed observations leave the
    # process boundary; never include child output in exceptions or reports.
    return {'exit_code': proc.returncode, 'stdout_sha256': hashlib.sha256(out).hexdigest(),
            'stderr_sha256': hashlib.sha256(err).hexdigest(), 'pristine': pristine,
            'assertion_ok': valid, 'success': proc.returncode == 0 and bool(out) and not err}


def validate_parser(case, obs):
    # Only checks reproducible from the redacted projection. Help prefixes
    # and error substrings are checked against the live streams in observe().
    fields = {'exit_code', 'stdout_sha256', 'stderr_sha256', 'pristine', 'assertion_ok', 'success'}
    if (set(obs) != fields or type(obs['exit_code']) is not int
            or any(type(obs[k]) is not bool for k in ('pristine', 'assertion_ok', 'success'))
            or any(not isinstance(obs[k], str) or not re.fullmatch('[0-9a-f]{64}', obs[k])
                   for k in ('stdout_sha256', 'stderr_sha256'))):
        raise ValueError('invalid CLI parser evidence')
    empty = hashlib.sha256(b'').hexdigest()
    out = obs['stdout_sha256'] != empty
    err = obs['stderr_sha256'] != empty
    success = obs['exit_code'] == 0 and out and not err
    rejected = obs['exit_code'] == 1 and not out and err
    assertion = case['assertion']
    if (assertion not in ('help', 'version', 'rejection') or obs['success'] != success
            or (obs['assertion_ok'] and not (rejected if assertion == 'rejection' else success))
            or (assertion == 'version' and obs['assertion_ok'] != (
                success and obs['stdout_sha256'] == hashlib.sha256(case['expected'].encode()).hexdigest()))):
        raise ValueError('inconsistent CLI parser assertion')


def listing_trace(case):
    # No dynamic identities or timestamps: the declarations specify every field.
    request_id = case.get('connection', {}).get('request_id', 'rp13b-' + case['scenario'])
    [(sent, received)] = case['exchanges']
    request = dict(type=sent, requestId=request_id, **case.get('options', {}))
    reply = dict(type=received, payload=dict(requestId=request_id, **case['listing']))
    return {'trace': [{'direction': 'in', 'message': request}, {'direction': 'out', 'message': reply}],
            'wire': [reply]}


def differences(node, rust, case):
    if case.get('driver') == 'cli-send':
        return prompt_file.differences(node, rust, case)
    if case.get('driver') in ('cli-list', restart_inspect.DRIVER):
        return cli_list_differences(node, rust, case)
    if case.get('driver') in ('cli-config', 'cli-plugin'):
        return cli_config_differences(node, rust, case)
    if case.get('driver') == 'sdk':
        for obs in (node, rust):
            validate_observation(case, obs)
        delta = [k for k in ('trace_sha256', 'disk_sha256', 'outcome', 'requests', 'received', 'sequence')
                 if node[k] != rust[k]]
        if 'host' in case:
            for obs in (node, rust):
                browser_host.check(case, obs, digest)
            delta.extend('host.' + k for k in sorted(node['host']) if node['host'][k] != rust['host'][k])
        if 'schedule' in case:
            for obs in (node, rust):
                schedule.check(case, obs, digest)
            delta.extend('schedule.' + k for k in sorted(node['schedule'])
                         if node['schedule'][k] != rust['schedule'][k])
        if 'signal' in case:
            for obs in (node, rust):
                session_signals.check(case, obs, digest)
            delta.extend('signal.' + k for k in sorted(node['signal']) if node['signal'][k] != rust['signal'][k])
        if 'workspace' in case:
            for obs in (node, rust):
                workspace_title.check(case, obs, digest)
            delta.extend('workspace.' + k for k in sorted(node['workspace'])
                         if node['workspace'][k] != rust['workspace'][k])
        if 'watch' in case:
            for obs in (node, rust):
                workspace_watch.check(case, obs, digest)
            delta.extend('watch.' + k for k in sorted(node['watch']) if node['watch'][k] != rust['watch'][k])
        if 'listing' in case:
            delta.extend('listing.' + k for k in ('wire', 'sdk') if node['listing'][k] != rust['listing'][k])
            expected = digest(listing_trace(case))
            if any(o['assertion_ok'] and o['trace_sha256'] != expected for o in (node, rust)):
                raise ValueError('list assertion disagrees with declared SDK or wire trace')
        if 'connection' in case:
            # Each operation is scored separately. Its sibling can differ even
            # when this reply is exact. The shared digest is checked as a group.
            delta.extend('connection.' + k for k in ('open', 'sent', 'first_reply_after', 'settled')
                         if node['connection'][k] != rust['connection'][k])
        if case['scenario'] == 'default-flags':
            delta.extend('defaults.' + k for k in ('wire', 'sdk') if node['defaults'][k] != rust['defaults'][k])
        if case.get('folder'):
            delta.extend('folder.' + k for k in sorted(node['folder']) if node['folder'][k] != rust['folder'][k])
            # Absent (null) and empty ([]) have no filesystem-dependent metadata.
            folder = case['folder']
            if not folder['names']:
                expected = digest({'path': folder['path'], 'entries': folder['names']})
                if any(o['assertion_ok'] and o['disk_sha256'] != expected for o in (node, rust)):
                    raise ValueError('folder assertion disagrees with disk digest')
        if case.get('initial'):
            delta.extend('config.' + k for k in sorted(node['config']) if node['config'][k] != rust['config'][k])
            # Check the full value and permissions, not just the one projected flag.
            initial = case['initial']
            daemon = dict(initial['daemon'], autoArchiveAfterMerge=config_value(case))
            expected = digest({'mode': 0o600, 'data': dict(initial, daemon=daemon)})
            if any(o['assertion_ok'] and o['disk_sha256'] != expected for o in (node, rust)):
                raise ValueError('config assertion disagrees with disk digest')
        for peer, obs in [('node', node), ('rust', rust)]:
            if not obs['assertion_ok']:
                delta.append(peer + '.assertion')
            if not obs['correlated']:
                delta.append(peer + '.correlation')
        return delta
    if 'driver' in case:
        raise ValueError('unknown evidence driver')
    for obs in (node, rust):
        validate_parser(case, obs)
    delta = [field for field in ('exit_code', 'stdout_sha256', 'stderr_sha256')
             if node[field] != rust[field]]
    for side, obs in [('node', node), ('rust', rust)]:
        if not obs['assertion_ok']:
            delta.append(side + '.assertion')
        if not obs['pristine']:
            delta.append(side + '.filesystem')
    return delta


def run_one(case, binary, oracle):
    node, base = oracle
    left = observe([node, base / 'cli/bin/paseo'], case)
    right = observe([binary], case)
    return result(case, left, right)


def run_cli_config(cases, binary, oracle):
    node, base = oracle
    left = cli_config_side(cases, [node, base / 'cli/bin/paseo'])
    right = cli_config_side(cases, [binary])
    return [result(c, l, r) for c, l, r in zip(cases, left, right, strict=True)]


def run_cli_send(cases, binary, oracle):
    if not cases:
        return []
    node, base = oracle
    legacy = cases[0]['behavior_id'].startswith('legacy:')
    prompt_file.check_batch(cases, legacy)
    prompt_file.check_version(base, legacy)
    left = prompt_file.side(cases, [node, base / 'cli/bin/paseo'], legacy)
    right = prompt_file.side(cases, [binary], legacy)
    return [result(c, l, r) for c, l, r in zip(cases, left, right, strict=True)]


def run_cli_inspect(cases, binary, oracle):
    if not cases:
        return []
    restart_inspect.check_batch(cases, cases[0]['behavior_id'].startswith('legacy:'))
    left = cli_list.exercise(cases, oracle, None)
    right = cli_list.exercise(cases, oracle, binary)
    return [result(c, l, r) for c, l, r in zip(cases, left, right, strict=True)]


def run_cli_list(cases, binary, oracle):
    left = cli_list_side(cases, oracle)
    right = cli_list_side(cases, oracle, binary)
    return [result(c, l, r) for c, l, r in zip(cases, left, right, strict=True)]


def run_sdk(cases, binary, oracle):
    if not cases:
        return []
    node = side(cases, oracle)
    rust = side(cases, oracle, binary)
    return [result(c, l, r) for c, l, r in zip(cases, node, rust, strict=True)]


def journey_info(case):
    return {k: case[k] for k in ('journey', 'step', 'boot')} if 'journey' in case else {}


def result(case, left, right):
    delta = differences(left, right, case)
    return {**journey_info(case), 'driver': case.get('driver', 'cli'), 'related': case.get('related', []),
            'case_id': case['case_id'], 'domain': case['domain'], 'behavior_id': case['behavior_id'],
            'scenario': case['scenario'], 'case_sha256': digest(case),
            'kind': 'rejection' if case['assertion'] == 'rejection' else 'positive',
            'node': left, 'rust': right, 'differences': delta,
            'status': 'different' if delta else 'matched'}
