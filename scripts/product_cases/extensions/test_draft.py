"""Review a just-collected private draft before pinning. Never used by the live gate."""
from copy import deepcopy
import os
from pathlib import Path
import stat
import unittest

from scripts.product_cases.extensions import render_history
from scripts.product_cases.extensions import (
    audit, bindings, build, claims, ledger, placements, profiles, regression, root_probe,
)
from scripts.product_cases.extensions.profiles import ROOT, VERSION, file_hash, read, run
from scripts.product_cases.extensions.test_recount import check_report, profile_reasons
from scripts.product_cases.extensions.test_scope_outcomes import changed_outcomes


def check_links(source, version, result, extensions, links):
    # A new digest alone cannot show that a case still belongs to the same decision.
    ledger.verify(links, ledger.digest(result['static']))
    rebuilt = deepcopy(source)
    local, dual = result['live'], result['dual']
    rows = local['results']
    root = root_probe.compare(rows[0]['node']['names'], rows[0]['rust']['names'])
    observed = dict(results=rows, mcp=local['mcp'], host_directory=local['host_directory'],
                    host_multiplexing=local['host_multiplexing'], host_routes=local['host_routes'],
                    root_differences=[dict(g._asdict()) for g in root],
                    different=[r['case_id'] for r in rows if r['differences']],
                    no_dual_success=[r['case_id'] for r in rows if not r['success_witness']])
    bindings.attach(version, rebuilt, observed, dual, extensions, result['alias_actions'], result['host_actions'])
    placements.attach(rebuilt, placements.summary(version, result['placements']['results']))
    rebuilt['capabilities'] = claims.review(version, observed, dual)
    observed['capabilities_without_action'] = rebuilt['capabilities']['without_action']
    ledger.verify(observed, local)
    ledger.verify(rebuilt, result['static'])


def changed_links(static):
    """Change an owner, a scope witness or a regression while preserving cardinality."""
    for group in ('history', 'cuts', 'candidates'):
        altered = deepcopy(static)
        if group == 'history':
            altered['history'][0]['owner'] = 'unassigned'
        elif group == 'cuts':
            cuts = altered['review']['cuts']
            cuts['plugins']['case_ids'][0] = cuts['speech']['case_ids'][0]
        else:
            candidates = altered['review']['candidates']
            candidates['doctor']['independent'] = candidates['force']['independent']
        yield group, altered


def check_products(stage, products, revision):
    manifest = stage / 'manifest.json'
    if (stage.is_symlink() or not stage.is_dir() or stat.S_IMODE(stage.stat().st_mode) != 0o700
            or manifest.is_symlink() or not manifest.is_file() or stat.S_IMODE(manifest.stat().st_mode) != 0o600
            or products.keys() != build.SOURCES.keys()
            or {p.name for p in stage.iterdir()} != {*build.SOURCES, 'manifest.json'}):
        raise ValueError('invalid draft product set')
    ledger.verify(products, read(manifest))
    for name, product in products.items():
        binary = stage / name
        if binary.is_symlink() or not binary.is_file() or stat.S_IMODE(binary.stat().st_mode) != 0o500:
            raise ValueError('invalid draft executable')
        workspace = build.SOURCES[name][0] if name in (build.HELPER, build.STATUS) else ROOT
        expected = dict(source='queued', git_sha=revision, lock_sha256=file_hash(workspace / 'Cargo.lock'),
                        sha256=file_hash(binary))
        ledger.verify(expected, product)


@unittest.skipUnless(os.environ.get('RP13L_DRAFT_DIR'), 'requires current, complete private draft')
class Draft(unittest.TestCase):
    def test_rebuild_before_pin(self):
        folder = Path(os.environ['RP13L_DRAFT_DIR']).resolve(strict=True)
        self.assertEqual(folder.parent, ROOT / 'target/rp13l')
        self.assertTrue(folder.name.startswith('audit-'))
        for name in ('review.json', 'observed.json'):
            self.assertFalse((folder / name).is_symlink())
        self.assertEqual(file_hash(folder / 'review.json'), os.environ['RP13L_DRAFT_SHA256'])
        draft, report = (read(folder / name) for name in ('review.json', 'observed.json'))
        plans, incidents = profiles.profiles()
        self.assertEqual(report['unbound_incidents'], incidents)
        stage = folder / 'products'
        revision = build.revision()
        check_products(stage, report['products'], revision)
        if os.environ.get('RP13L_CONTROL_DIR'):
            control = Path(os.environ['RP13L_CONTROL_DIR']).resolve(strict=True)
            if control != stage:
                for name, product in report['products'].items():
                    self.assertEqual(file_hash(control / name), product['sha256'])
        _, rust = audit.discover(stage / build.HELPER)
        extensions = report['extensions']
        _, inventory = regression.reverse.load_reverse(plans[VERSION]['plan'])
        checked = render_history.summarize(regression.reverse, inventory, extensions['results'])
        ledger.verify(dict(checked, stop_stderr_sha256=extensions['stop_stderr_sha256']), extensions)
        expected = dict(schema=1, inputs=ledger.inputs(), profiles={})
        for version, frozen, source in audit.check_registrations(plans, rust, lambda *_: None):
            result = report['profiles'][version]
            dual, local = result['dual'], result['live']
            ledger.verify(run.summarize(plans[version]['plan'], 'all', report['products'][build.CLI],
                                        dual['results'], legacy=version != VERSION,
                                        references=dual['reference_only']), dual)
            live = audit.observations()[version]
            ledger.verify(live['cases'], ledger.digest(local['results']))
            ledger.verify(live['mcp'], ledger.digest(local['mcp']))
            if version == VERSION:
                ledger.verify(live['extensions'], regression.fingerprint(extensions))
                ledger.verify(live['tui'], ledger.digest(report['tui']))
            links = draft['profiles'][version]['live']['links']
            check_links(source, version, result, extensions, links)
            for group, altered in changed_links(result['static']):
                with self.subTest(version=version, group=group), self.assertRaises(ValueError):
                    check_links(source, version, dict(result, static=altered), extensions, ledger.digest(altered))
            for change, altered in changed_outcomes(result['static']):
                with self.subTest(version=version, change=change), self.assertRaisesRegex(ValueError, 'scope outcome'):
                    profile_reasons(version, dict(result, static=altered), plans[version]['plan'])
            hosts = [r for r in dual['results'] if r.get('journey') == 'cli-host']
            live.update(links=links, dual=ledger.execution(dual['results']),
                        reference=ledger.execution(dual['reference_only']),
                        pending=ledger.digest(dual['unimplemented']),
                        placements=ledger.execution(result['placements']['results']),
                        alias_actions=ledger.execution(result['alias_actions']),
                        host_actions=ledger.execution(result['host_actions']),
                        host_directory=ledger.execution(local['host_directory']),
                        host_multiplexing=ledger.execution(local['host_multiplexing']),
                        host_routes=ledger.execution(local['host_routes']),
                        messages=ledger.execution(result['messages']),
                        host_history=ledger.execution(sorted(hosts, key=lambda r: r['step'])),
                        send_render=ledger.execution(result['send_render']),
                        send_history=ledger.execution([r for r in dual['results'] if r['driver'] == 'cli-send']),
                        rust_status=ledger.execution(result['rust_status']),
                        sdk_events=ledger.digest(result['sdk_events']),
                        sdk_repeat=ledger.digest(result['sdk_repeat']))
            expected['profiles'][version] = dict(static=frozen, live=live)
        self.assertEqual(report['blockers'], bindings.unresolved(report))
        check_report(report, plans)
        audit.check_sources(draft['inputs'], plans)
        ledger.guard(expected, draft)
        self.assertEqual(build.revision(), revision)
