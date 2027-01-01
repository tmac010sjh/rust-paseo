"""Use the shared Rust contracts, keeping live PID evidence for the refused stop."""
from functools import cache
import json
from pathlib import Path
import select
import socket
import subprocess
import tempfile

from . import cli_peer, render_history
from .profiles import catalog
from extensions import PROBES, digest, doctor_output, identity, sha
from oracle import isolated_env
import extension_actions
import extension_doctor
import extension_lists
import extension_placements
import extension_remote
import extension_worker
import reverse

HOST_PLAN = '60e72ee76770a65b69cb704d2d0c5e84de8f36d113f1e6191e8a153c765fb695'
STOP = 'rp13b.extensions.cli.agent.stop.action-refused.r1'
OFFLINE = {identity(p)['case_id']:p[3] for p in PROBES if p[3] in ('json', 'table')}
ONLINE = {case['case_id'] for case in extension_worker.worker_cases() if case['args'][0] == 'doctor'}
ONLINE.update(extension_doctor.identity(name)['case_id'] for name in extension_doctor.NAMES)


def refusal(pid):
    details = (f'phase=cancel_agent; currentAgent={extension_actions.AGENT}; confirmedStopped=[]; '
               f'requestPrefix=cli-{pid}-; inspect the target and retry stop to confirm termination')
    error = dict(code='action_refused', message='Fixture refused', details=details)
    return (json.dumps(dict(error=error), indent=2) + '\n').encode()


def stop_digest(raw, pid):
    return sha(refusal('$PID') if raw == refusal(pid) else raw)


def stop(binary, meta, calls, outputs):
    # extension_lists.probe discards both PID and stderr. Own this single
    # exchange so the PID can be checked before the raw bytes are discarded.
    if meta['case_id'] != STOP or meta['tty'] or meta['args'] != ['agent','stop','abcdeff','--format=json']:
        raise ValueError('unexpected stop invocation')
    with tempfile.TemporaryDirectory(prefix='rp13l-stop-') as tmp, socket.socket() as listener:
        root = Path(tmp)
        home = root / 'home'
        home.mkdir(mode=0o700)
        before = (home.stat().st_ctime_ns, root.stat().st_ctime_ns)
        listener.bind(('127.0.0.1', 0))
        port = listener.getsockname()[1]
        if port == 6767:
            raise ValueError('reserved port')
        listener.listen(1)
        listener.settimeout(6)
        args = [binary, '--host', f'ws://127.0.0.1:{port}/ws', *meta['args']]
        env = dict(isolated_env(home), PATH=str(root / 'empty'), TERM='xterm-256color')
        del env['NO_COLOR']
        with subprocess.Popen(args, cwd=root, env=env, stdin=subprocess.DEVNULL, start_new_session=True,
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE) as proc:
            try:
                trace = cli_peer.exchange(listener, proc.pid, calls, root)
                out, err = proc.communicate(timeout=6)
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.communicate()
        if select.select([listener], [], [], 0)[0]:
            raise ValueError('additional stop connection')
        unchanged = (list(root.iterdir()) == [home] and not home.is_symlink() and not any(home.iterdir())
                     and before == (home.stat().st_ctime_ns, root.stat().st_ctime_ns))
        row = dict(meta, exit_code=proc.returncode, stdout_sha256=sha(out), stderr_sha256=sha(err),
                   trace=trace, unchanged=unchanged)
        row['assertion_ok'] = extension_lists.valid(row, outputs)
        row['evidence_sha256'] = digest(row)
        return row, stop_digest(err, proc.pid)


def host_summary(row):
    # Rust serializes the typed HostSummary in declaration order. Check the
    # rendered fields independently of the peer that prepares the RPC reply.
    rid = row['registrationId']
    return dict(registrationId=rid, serverId=row['serverId'], label=row['label'],
                source=dict(id='local', key=rid), metadata=dict(sorted(row.get('metadata', {}).items())),
                enabled=row['enabled'], status=row['status'], targetDescription='local fixture',
                lastOnlineAt=None, nextRetryAt=None, error=None)


@cache
def _host_contract():
    """Exact Rust displays for the private, complete HostSummary fixture."""
    render_history.check_current()
    cases = [case for case in (*render_history.list_cases(), *render_history.action_cases()) if case[0]['args'][0] == 'host']
    if catalog.digest(cases) != HOST_PLAN:
        raise ValueError('unreviewed host rendering plan')
    summaries = {path: (host_summary(row), quiet) for path, _, _, row, quiet in render_history.host_contracts()}
    directory = [host_summary(row) for row in render_history.fixture('host')[-1]]
    formats = {step: fmt for step, _, fmt in extension_lists.STEPS}
    records, failed = {}, []
    for meta, calls, public in cases:
        path = meta['behavior_id'].removeprefix('rust:cli:')
        scenario = meta['scenario']
        fmt = formats[scenario]
        streams = public
        if fmt != 'error':
            if path == 'host.ls':
                # The public list YAML formatter only supports flat rows.
                out = ('\n'.join(extension_actions.yaml(directory)) if fmt == 'yaml'
                       else extension_lists.render('host', directory, fmt))
            else:
                out = extension_actions.display(path, *summaries[path], fmt, scenario)
            streams = 0, sha((out + '\n').encode()), sha(b'')
        code, stdout, stderr = streams
        trace = [name for request, (kind, _) in calls for name in (request['type'], kind)]
        record = dict(meta, exit_code=code, stdout_sha256=stdout, stderr_sha256=stderr,
                      trace=trace, unchanged=True, assertion_ok=streams == public)
        records[meta['case_id']] = catalog.digest(record)
        if not record['assertion_ok']:
            failed.append(meta['case_id'])
    return records, tuple(failed)


def host_displays():
    records, _ = _host_contract()
    return records


def expected_failures():
    """Keep the public rendering failures and refused stop blocking in execution order."""
    _, failed = _host_contract()
    return [*failed, STOP]


def case_ids():
    """Rebuild the Rust-only run order from declarations, never from receipts."""
    summary = dict(additional_global_placements=extension_placements.reviewed_placements())
    ids = [identity(probe)['case_id'] for probe in PROBES]
    ids.extend(meta['case_id'] for meta, _ in extension_placements.cases(summary))
    ids.extend(case['case_id'] for case in extension_worker.worker_cases())
    ids.extend(extension_doctor.identity(name)['case_id'] for name in reverse.NAMES)
    ids.extend(extension_remote.identity(name)['case_id'] for name in reverse.REMOTE)
    for source in (extension_lists, extension_actions, reverse.extension_daemon, reverse.extension_restart):
        ids.extend(meta['case_id'] for meta, _, _ in source.cases())
    if len(set(ids)) != len(ids):
        raise ValueError('duplicate extension case declaration')
    return ids


def project(row, stop_sha=None):
    # Called after the common assertion, identity and exact output validators.
    item = dict(row)
    if item.pop('evidence_sha256') != digest(item):
        raise ValueError('changed evidence after validation')
    cid = item['case_id']
    expected = host_displays().get(cid)
    if expected is not None and catalog.digest(item) != expected:
        raise ValueError('unreviewed host rendering: ' + cid)
    if cid == STOP:
        if stop_sha not in (item['stderr_sha256'], sha(refusal('$PID'))):
            raise ValueError('missing validated stop observation')
        item['stderr_sha256'] = stop_sha
    elif item['assertion_ok'] is True and cid in OFFLINE:
        fmt = OFFLINE[cid]
        if item['observation'] not in (fmt+'-ok',fmt+'-low'):
            raise ValueError('unknown doctor template')
        item['stdout_sha256'] = sha(doctor_output('$HOME', '$AVAILABLE', '$TOTAL',
                                                 item['observation'] == fmt+'-low', fmt))
    elif item['assertion_ok'] is True and cid in ONLINE:
        if not item['normalized_sha256']:
            raise ValueError('unverified doctor output')
        item['stdout_sha256'] = item['normalized_sha256']
    return item


def execute(plan, binary):
    # Match reverse.run_extensions and retain its entire independent checker.
    declared, summary = reverse.load_reverse(plan)
    hashes = reverse.audit_candidate(binary, declared)
    rows = reverse.extension_cases(binary)
    options = reverse.run_placements(summary, binary, hashes)
    version = reverse.check_placements(summary, options, rows[0]['control_sha256'])
    rows.extend(options)
    rows.extend(reverse.run_worker(binary, version))
    rows.extend(cli_peer.probe(binary, name) for name in reverse.NAMES)
    rows.extend(cli_peer.probe_remote(binary, name) for name in reverse.REMOTE)
    rows.extend(cli_peer.render(binary, *case) for case in render_history.list_cases())
    stopped = None
    for case in render_history.action_cases():
        if case[0]['case_id'] == STOP:
            row, stopped = stop(binary, *case)
        else:
            row = cli_peer.render(binary, *case)
        rows.append(row)
    rows.extend(reverse.extension_daemon.run(binary))
    rows.extend(reverse.extension_restart.run(binary))
    if not stopped:
        raise ValueError('missing stop refusal')
    result = render_history.summarize(reverse, summary, rows)
    result['stop_stderr_sha256'] = stopped
    return result


def fingerprint(report):
    from .ledger import execution
    rows = report['results']
    hosts = host_displays()
    ids = [r['case_id'] for r in rows]
    if [cid for cid in ids if cid in hosts or cid == STOP] != [*hosts, STOP]:
        raise ValueError('incomplete or reordered host renderings and stop refusal')
    if report['failed'] != [r['case_id'] for r in rows if r['assertion_ok'] is not True]:
        raise ValueError('incomplete or mislabeled regression report')
    stable = [project(row, report['stop_stderr_sha256']) for row in rows]
    return dict(execution(stable), failed=report['failed'], unimplemented=report['unimplemented'],
                inventory=catalog.digest(report['inventory']))
