"""Read-only RP-13L gate. Only a full, fresh run can be compared to a reviewed ledger."""
import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import traceback

from . import (alias_actions, bindings, build, claims, cli_peer, companions, exercise, inventory, ledger, messages, placements,
               host_actions, host_history, host_routes, profiles, regression, review, rust_status, sdk_events, sdk_repeat,
               send_history, send_render)
from .node_batch import node_batch
from .pins import FROZEN_SHA256, OBSERVATIONS_SHA256, REGISTRATIONS_SHA256
from .profiles import HERE, ROOT, VERSION, catalog, file_hash, read, run, unique


def baseline():
    path = HERE / 'frozen.json'
    if not FROZEN_SHA256 or path.is_symlink() or file_hash(path) != FROZEN_SHA256:
        raise ValueError('missing or changed reviewed ledger')
    return read(path)


def registrations():
    path = HERE / 'registrations.json'
    if path.is_symlink() or file_hash(path) != REGISTRATIONS_SHA256:
        raise ValueError('missing or changed registration freeze')
    data = read(path)
    if set(data) != set(review.VERSIONS):
        raise ValueError('incomplete registration freeze')
    return data


def observations():
    path = HERE / 'observations.json'
    if path.is_symlink() or file_hash(path) != OBSERVATIONS_SHA256:
        raise ValueError('missing or changed observation freeze')
    data = read(path)
    ledger.check_observations(data)
    return data


def check_registrations(plans, rust, progress):
    if set(plans) != set(review.VERSIONS):
        raise ValueError('missing plan')
    expected = registrations()
    for version in review.VERSIONS:
        progress(version, 'static')
        current, evidence = ledger.static(plans[version], version, rust)
        ledger.verify(expected[version], current)
        yield version, current, evidence


def discover(helper):
    with tempfile.TemporaryDirectory(prefix='rp13l-registration-') as tmp:
        data = subprocess.check_output([helper], env={'HOME':tmp, 'PASEO_HOME':tmp, 'TMPDIR':tmp},
                                       cwd=tmp, timeout=15, stderr=subprocess.DEVNULL)
        if list(Path(tmp).iterdir()):
            raise ValueError('registration helper has side effects')
    registration = json.loads(data, object_pairs_hook=unique)
    rust = inventory.rust_sources()
    for (kind, name), value in inventory.registration(registration).items():
        inventory.put(rust, kind, name, value)
    return registration, rust


def output_folder(prefix):
    folder = ROOT / 'target' / 'rp13l'
    if not folder.resolve().is_relative_to(ROOT):
        raise ValueError('output outside worktree')
    folder.mkdir(mode=0o700, parents=True, exist_ok=True)
    return Path(tempfile.mkdtemp(prefix=prefix, dir=folder))


def save_extension_fields(extensions):
    # Use the same PID and doctor projections as fingerprint(). Only declared
    # IDs are printable. Hash keys too, so a new response field cannot leak.
    fields = {}
    for cid, row in zip(regression.case_ids(), extensions['results'], strict=True):
        if row['case_id'] != cid:
            raise ValueError('extension regression plan drift')
        item = regression.project(row, extensions['stop_stderr_sha256'])
        fields[cid] = {catalog.digest(k): catalog.digest(v) for k, v in item.items()}
    path = output_folder('incomplete-') / 'extension-fields.json'
    run.write_report(path, fields)
    print('rp13l diagnostic', path.relative_to(ROOT), file=sys.stderr)


def verify_observations(live, extensions):
    expected = observations()
    try:
        ledger.check_observations(live)
        ledger.verify(expected, live)
    except ValueError:
        # A diagnostic failure must never replace the original audit failure.
        try:
            if live[VERSION]['extensions']['evidence'] != expected[VERSION]['extensions']['evidence']:
                save_extension_fields(extensions)
        except Exception:
            print('rp13l extension diagnostic unavailable', file=sys.stderr)
        raise


def collect(plans, incidents, products, inputs, progress, *, local_only=False):
    """All inputs are live objects from one invocation. No report-loading path."""
    cli, identity = products[build.CLI]
    daemon, _ = products[build.DAEMON]
    tui, _ = products[build.TUI]
    helper, _ = products[build.HELPER]
    registration, rust = discover(helper)
    current = dict(schema=1, inputs=inputs, profiles={})
    report = dict(products={k:v[1] for k,v in products.items()}, profiles={}, unbound_incidents=incidents,
                  tui=companions.tui(tui, registration))
    for version, frozen, static in check_registrations(plans, rust, progress):
        current['profiles'][version] = dict(static=frozen)
        report['profiles'][version] = dict(static=static)

    live = {}
    for version, profile in plans.items():
        progress(version, 'local')
        result = exercise.extra(profile, cli, version)
        mcp = companions.compare(profile, version, daemon, rust)
        live[version], report['profiles'][version]['live'] = ledger.live(version, result, mcp)
        current['profiles'][version]['live'] = live[version]
    progress(VERSION, 'extensions')
    report['public_doctor_rejection'] = cli_peer.public_rejection(cli)
    report['public_host_rejection'] = cli_peer.public_host_rejection(cli)
    report['public_host_list'] = cli_peer.public_list_rejections(cli)
    report['public_send_rejection'] = cli_peer.public_send_rejection(cli)
    report['extensions'] = regression.execute(plans[VERSION]['plan'], cli)
    cli_peer.check_doctor_pair(report['public_doctor_rejection'], report['extensions']['results'])
    live[VERSION].update(tui=catalog.digest(report['tui']),
                         extensions=regression.fingerprint(report['extensions']))
    verify_observations(live, report['extensions'])
    if local_only:
        return current, report
    for version, profile in plans.items():
        evidence = report['profiles'][version]
        live[version]['host_directory'] = ledger.execution(evidence['live']['host_directory'])
        live[version]['host_multiplexing'] = ledger.execution(evidence['live']['host_multiplexing'])
        progress(version, 'registered-host-routes')
        evidence['live']['host_routes'] = host_routes.execute(version, profile, cli)
        live[version]['host_routes'] = ledger.execution(evidence['live']['host_routes'])
        progress(version, 'message-delivery')
        evidence['messages'] = messages.execute(version, profile, cli)
        live[version]['messages'] = ledger.execution(evidence['messages'])
        progress(version, 'placements')
        rows = placements.execute(version, profile, cli)
        checked = placements.summary(version, rows)
        placements.verify(version, checked)
        evidence['placements'] = dict(results=rows, summary=checked)
        live[version]['placements'] = checked['execution']
        progress(version, 'alias-actions')
        action_rows = alias_actions.execute(version, profile, cli)
        alias_actions.summary(version, action_rows)
        evidence['alias_actions'] = action_rows
        live[version]['alias_actions'] = ledger.execution(action_rows)
        progress(version, 'host-actions')
        evidence['host_actions'] = host_actions.execute(version, profile, cli)
        live[version]['host_actions'] = ledger.execution(evidence['host_actions'])
        progress(version, 'send-render')
        batch = send_render.execute(version, cli)
        if batch['snapshot_sha256'] != profile['snapshot']:
            raise ValueError('wrong send rendering snapshot')
        evidence['send_render'] = batch['rows']
        live[version]['send_render'] = ledger.execution(batch['rows'])
        progress(version, 'rust-status')
        evidence['rust_status'] = rust_status.execute(version, profile, products[build.STATUS][0], cli)
        live[version]['rust_status'] = ledger.execution(evidence['rust_status'])
        progress(version, 'dual')
        result = exercise.public(profile, cli, identity, version, progress)
        if result['candidate'] != identity or result['snapshot_sha256'] != profile['snapshot']:
            raise ValueError('wrong execution provenance')
        evidence['dual'] = result
        live[version]['host_history'] = ledger.execution(host_history.checked_rows(version, result))
        live[version]['send_history'] = ledger.execution(send_history.checked_rows(version, result))
        progress(version, 'sdk-events')
        evidence['sdk_events'] = sdk_events.check(version, result, evidence['static']['entries'])
        progress(version, 'sdk-repeat')
        evidence['sdk_repeat'] = sdk_repeat.execute(version, profile, cli, result, evidence['static']['entries'])
        bindings.attach(version, evidence['static'], evidence['live'], result, report['extensions'],
                        action_rows, evidence['host_actions'])
        placements.attach(evidence['static'], checked)
        proof = claims.review(version, evidence['live'], result)
        evidence['static']['capabilities'] = proof
        evidence['live']['capabilities_without_action'] = proof['without_action']
        live[version].update(dual=ledger.execution(result['results']),
                             sdk_events=catalog.digest(evidence['sdk_events']),
                             sdk_repeat=catalog.digest(evidence['sdk_repeat']),
                             reference=ledger.execution(result['reference_only']),
                             pending=catalog.digest(result['unimplemented']),
                             links=catalog.digest(evidence['static']))
    report['blockers'] = bindings.unresolved(report)
    return current, report


def check_sources(before, plans):
    ledger.verify(before, ledger.inputs())
    with node_batch():
        for version, profile in plans.items():
            snapshot = profile['folder'] / 'snapshot.json'
            if file_hash(snapshot) != profile['snapshot']:
                raise ValueError('upstream snapshot changed')
            profiles.verify_sources(read(snapshot), legacy=version != VERSION)


def static_only(progress):
    before, revision = ledger.inputs(), build.revision()
    with build.queued(build.HELPER) as (helper, meta):
        if meta['git_sha'] != revision:
            raise ValueError('source changed during build')
        _, rust = discover(helper)
        plans, incidents = profiles.profiles()
        counts = {v: data['counts'] for v, _, data in check_registrations(plans, rust, progress)}
        check_sources(before, plans)
    print(json.dumps(dict(registrations=counts, unbound_incidents=len(incidents), behavior_checked=False)))
    return 1  # Static agreement never grants product approval.


def retain_products(folder, products, revision):
    """Save the pinned copies before their context managers remove them."""
    if products.keys() != build.SOURCES.keys():
        raise ValueError('incomplete draft products')
    stage = folder / 'products'
    if stage.exists() or stage.is_symlink():
        raise FileExistsError(stage)
    with tempfile.TemporaryDirectory(dir=folder) as tmp:
        saved = Path(tmp)
        identities = {}
        for name, (binary, identity) in products.items():
            workspace = build.SOURCES[name][0] if name in (build.HELPER, build.STATUS) else ROOT
            copy = saved / name
            shutil.copyfile(binary, copy)
            copy.chmod(0o500)
            expected = dict(source='queued', git_sha=revision, lock_sha256=file_hash(workspace / 'Cargo.lock'),
                            sha256=file_hash(copy))
            ledger.verify(expected, identity)
            identities[name] = expected
        run.write_report(saved / 'manifest.json', identities)
        saved.rename(stage)


def fresh(progress, *, local_only=False, draft_dir=None):
    observations()  # Reject a stale plan before entering the global build queue.
    before, revision = ledger.inputs(), build.revision()
    with (build.queued(build.HELPER) as helper, build.workspace() as products,
          build.queued(build.STATUS) as status):
        products[build.STATUS] = status
        products[build.HELPER] = helper
        if any(meta['git_sha'] != revision for _,meta in products.values()):
            raise ValueError('source changed during builds')
        if draft_dir is not None:
            retain_products(draft_dir, products, revision)
            print('rp13l products', (draft_dir / 'products').relative_to(ROOT), file=sys.stderr, flush=True)
        plans, incidents = profiles.profiles()
        current, report = collect(plans, incidents, products, before, progress, local_only=local_only)
        check_sources(before, plans)
    return current, report


def publish(current, report, *, draft_dir=None):
    # A new, private directory per run. The tool never replaces a baseline or
    # consults earlier reports, even if the previous invocation was interrupted.
    draft = draft_dir is not None
    out = draft_dir if draft else output_folder('audit-')
    run.write_report(out / 'review.json', current)
    run.write_report(out / 'observed.json', report)
    print(json.dumps(dict(folder=str(out.relative_to(ROOT)), blockers=report['blockers'],
                          sha256=file_hash(out / 'review.json'), draft=draft)))
    if draft:
        return 2
    ledger.guard(baseline(), current, require_current=True)
    return int(bool(report['blockers']))


def incomplete(stage, exc):
    # Never print subprocess arguments, peer output, environment or credentials.
    print(f'rp13l incomplete ({stage}, {type(exc).__name__})', file=sys.stderr)
    if stage == VERSION + ' extensions':
        for error in (exc, exc.__cause__ or exc.__context__):
            if error is None:
                continue
            for frame, line in traceback.walk_tb(error.__traceback__):
                path = Path(frame.f_code.co_filename)
                if path.parent in (HERE, HERE.parent / 'common'):
                    print('rp13l trace', type(error).__name__, f'{path.name}:{line}', file=sys.stderr)
    return 2


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--registrations', action='store_true', help='check static freeze only, exits 1 or 2')
    mode.add_argument('--observations', action='store_true', help='check local probes only, exits 1 or 2')
    mode.add_argument('--draft', action='store_true', help='collect a new review draft, always exits 2')
    args = parser.parse_args()
    stage = 'preflight'

    def progress(version, step):
        nonlocal stage
        stage = version + ' ' + step
        print('rp13l', stage, file=sys.stderr, flush=True)

    try:
        if os.environ.get('PRODUCT_CASES_ORACLE', 'mirror') != 'mirror':
            raise ValueError('expected read-only mirrors')
        if args.registrations:
            return static_only(progress)
        if args.observations:
            current, _ = fresh(progress, local_only=True)
            print(json.dumps(dict(observations={v: parts['live']['cases']
                                                for v, parts in current['profiles'].items()}, full_plan=False)))
            return 1
        if not args.draft:
            ledger.verify(baseline()['inputs'], ledger.inputs())
        draft_dir = output_folder('audit-') if args.draft else None
        current, report = fresh(progress, draft_dir=draft_dir)
        stage = 'ledger'
        return publish(current, report, draft_dir=draft_dir)
    except Exception as exc:
        return incomplete(stage, exc)


if __name__ == '__main__':
    raise SystemExit(main())
