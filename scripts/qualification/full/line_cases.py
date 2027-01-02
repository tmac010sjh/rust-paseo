"""Reviewed, named checks from legacy drivers with line-oriented output."""
import re

from ledger import Evidence
from runtime import bundle, check


# These are ID contracts, not a fallback matcher for arbitrary scripts.
# Keep variable numbers out of IDs and require meaningful nonempty counts.
N = r'[1-9]\d*'
QUEUE = 'crates/paseo-daemon/tests/queue_reconnect.mjs'
QUEUE_SHARD = f'scenario:{QUEUE}:default'
MERGE = 'scripts/git_merge_map/verify.py'
CATALOG = 'scripts/product_cases/catalog/verify.py'
CHECKS = {
    MERGE: {
        'default': ('PASS RP-6F: 100 explicit branches, repeatable JSON, ancestry/patches/merges, revert/squash, '
                    'overlaps, uncertain histories, input boundaries and unchanged Git state'),
    },
    CATALOG: {
        'current': re.escape("catalog PASS: {'cli': 137, 'ws': 545, 'api': 843, 'config': 170, 'history': 33}, "
                             "1305 disjoint cases; mutations rejected"),
        'legacy': (r'separate 0\.18\.2: 134 CLI paths, 520 WS registrations, 699 APIs, 150 config, '
                   r'1263 cases, 7 parser probes plus offline, CLI list and SDK actions'),
        'extensions': r'Rust-only audit: 43 candidate paths, 342 repository wire registrations \(not handler evidence\)',
        'sdk': r'real Node/Rust SDK: (?:[1-9]|[1-9]\d|1[0-2]\d|13[0-7])/137 matched; all six domains exercised',
        'transport': (rf'real Node/Rust probes \+ transport \({N} cases, \d+ differences, {N} unimplemented checks\); '
                      'NOT a full parity pass'),
    },
    QUEUE: {
        'reconnect': 'Queue reconnect, failed write, retry, cancellation and restart passed',
    },
    'scripts/cli_manual/verify.py': {
        'repeat': rf'PASS: two isolated --help traversals, {N} identical files, {N} bytes',
        'pages': rf'PASS: {N} command pages \+ index, links, parameters, defaults and {N} global options match',
        'drift': 'PASS: removed page, broken link, changed default and completion drift rejected',
    },
    'scripts/completions/verify.py': {
        'help': rf'PASS real --help: {N} pages, coverage and all three files match',
        **{f'{shell}-sets': rf'PASS {shell}: {N} exact command, option and enum candidate sets'
           for shell in ('bash', 'fish')},
        **{f'{shell}-tabs': rf'PASS {shell}: {N} interactive Tab edits' for shell in ('bash', 'zsh')},
        'fish-complete': rf'PASS fish: {N} complete -C cases',
    },
    'scripts/promote_delta/verify.py': {
        name: rf'PASS {name} \({fmt}, real Git, read-only CLI\)'
        for name, fmt in [('filtered_and_reverted', 'sha1'), ('hunks_and_history', 'sha256'),
                          ('renamed_and_incomplete', 'sha1'), ('boundaries', 'sha1')]
    },
    'scripts/release_notices/verify.py': {
        'registry': rf'OK real: {N} locked, {N} dependencies, {N} covered, {N} file digests verified; gaps: .+',
        'fixtures': 'OK isolated: reproducible twin versions, mixed sources, cache gaps, duplicates and invalid evidence',
        'rejection': 'OK invalid inputs: stale/duplicate SBOM, duplicated lock and sanitized diagnostics',
    },
    'scripts/release_sbom/verify.py': {
        'reproducible': rf'OK reproducible: {N} locked packages, {N} edges, {N} members, \d+ multi-version names',
        'replacement': rf'OK replaced getrandom .+ -> .+ in copy, {N} edges; missing/ambiguous refs rejected',
        'qualified': 'OK source-qualified edges, checksum-only change, workspace mismatch and redaction',
    },
    'scripts/schema_diff/verify.py': {
        'reorder': rf'PASS full self and equivalent reorder: {N} roots, {N} nodes',
        'renumber': 'PASS full controlled additions/removals and stable field paths after renumbering',
        'roots': 'PASS selected roots, receive/send gates and missing root diagnostic',
        'recursive': 'PASS recursive graph, record edge, shared type, literal identity, default and invalid input',
        'units': 'PASS UTF-16 emoji, unit conversions, length bounds, array units and unknown checks',
        'optional': 'PASS optional vs nullable, ordinary vs strict objects',
        'metadata': 'PASS integer boundaries, future metadata and transformed values',
        'unchanged': r'PASS schema diff \(offline, original schema unchanged\)',
    },
    'scripts/shell_context/verify.py': {
        'cli': rf'PASS CLI: {N} help pages, {N} command groups',
        'bash': rf'PASS bash: {N} real Tab edits \+ exact candidates, \d+ mid-line, \d+ negative',
        'zsh': rf'PASS zsh: {N} real Tab edits, \d+ mid-line, \d+ negative',
        'fish': rf'PASS fish: {N} complete -C candidate sets',
    },
    'scripts/tui/verify.py': {
        'offline': 'PASS offline snapshots, filters, replay, malformed input, bounds and redaction',
        'status': r'PASS worktree CLI status and doctor --offline --json \(error -> ok\)',
        'pty': r'PASS PTY input, resize, exit and restoration \(Linux (aarch64|x86_64)\)',
    },
    'scripts/tui_resize/verify.py': {
        name: 'PASS filtered PTY resize, exit=' + re.escape(f'{finish} ({code}), terminal restored')
        for name, finish, code in [('quit', "b'q'", 0), ('ctrl-c', repr(b'\x03'), 130),
                                   ('sigint', '<Signals.SIGINT: 2>', 130), ('sigterm', '<Signals.SIGTERM: 15>', 143)]
    },
    'scripts/tui_retention/verify.py': {
        f'valid-{n}': rf'PASS valid={n} bytes={N} kept={min(n, 32)} .+ plain\+PTY screens=.+ exit=.+ restored'
        for n in (31, 32, 33, 4091)
    },
    'scripts/wire_catalog/verify.py': {
        'table': rf'PASS complete table: {N} roots, {N} nodes, 342 messages \(5\+3 WS, 160\+174 session\)',
        'golden': rf'PASS explicit golden evidence: {N} observations, {N} distinct keys',
        'reorder': 'PASS byte-identical report after full node, root, field, option and evidence reorder',
        'redaction': 'PASS observed/unobserved/unknown isolation, duplicate counts and payload redaction',
        'recursive': 'PASS recursive anonymous types, aliased roots/options/tags, defaults, nulls and invalid discriminators',
        'rejection': 'PASS bad roots, dangling aliases and missing inner/item/output rejected without partial output',
    },
    'scripts/ws_fragments/verify.py': {
        name: rf'PASS {name}(?: \(.+\))?' for name in ('fragments', 'slow_reader', 'close_between_frames', 'eof_in_frame')
    },
}
WEB = 'tests/web-permission-modes.mjs'
WEB_CHECKS = {
    'default': {provider + '/' + mode: f'PASS {provider} {mode}'
                for provider, modes in [('codex', ['auto-review', 'full-access', 'auto']),
                                        ('claude', ['auto', 'bypassPermissions', 'plan']),
                                        ('antigravity', ['acceptEdits', 'bypassPermissions', 'plan'])]
                for mode in modes},
    'folders': {'existing': 'PASS search and add existing project', 'new': 'PASS create and register new folder'},
}
SOURCES = [*CHECKS, 'crates/paseo-daemon/tests/fixtures/provider_peer.py',
           WEB, 'tests/web-project-folders.mjs', 'scripts/tui_retention/replay.py']


def declared(root, sources, matrix):
    check({path: bundle.sha256(root / path) for path in SOURCES} == sources, 'line_source_drift')
    expected = {(path, 'default'): rules for path, rules in CHECKS.items()}
    expected.update({(WEB, variant): rules for variant, rules in WEB_CHECKS.items()})
    actual = {(path, item['id']) for path, variants in matrix.items() for item in variants
              if item['proof'] == 'named-lines'}
    check(expected.keys() == actual, 'missing_line_matrix')
    for (path, variant), rules in expected.items():
        check(rules and len(set(rules.values())) == len(rules), 'duplicate_line_rule')
        for pattern in rules.values():
            re.compile(pattern)
        matrix[path] = [dict(item, case_ids=list(rules)) if item['id'] == variant else item
                        for item in matrix[path]]


def observed(path, variant, code, output):
    rules = WEB_CHECKS[variant] if path == WEB else CHECKS[path]
    rows = []
    error = 'scenario_exit' if code else ''
    lines = output.decode(errors='replace').splitlines()
    if path in (MERGE, CATALOG):
        # The catalog prints progress before its five fixed closing lines.
        # Only the full ordered summary is evidence of completed checks.
        if code:
            return Evidence(code, 0, [], error)
        tail = lines[-len(rules):]
        valid = (len(tail) == len(rules) and (path == CATALOG or len(lines) == 1)
                 and all(re.fullmatch(pattern, line) for pattern, line in zip(rules.values(), tail))
                 and not any(re.match(r'(?i)^\s*(skip(?:ped)?|unsupported|not supported|fail(?:ed)?|error)\b', line)
                             or any(re.fullmatch(pattern, line) for pattern in rules.values())
                             for line in lines[:-len(rules)]))
        if not valid:
            return Evidence(code, 0, [], 'scenario_evidence_missing')
        return Evidence(code, len(tail), [(name, 'passed') for name in rules])
    for line in lines:
        if path == 'scripts/shell_context/verify.py':
            failed = re.fullmatch('FAIL shell-context (bash|zsh|fish)', line)
            if failed:
                rows.append((failed[1], 'failed'))
                error = 'shell_context_failed'
                continue
        if re.match(r'(?i)^\s*(skip(?:ped)?|unsupported|not supported|fail(?:ed)?|error)\b', line):
            error = error or 'incomplete_line_scenario'
        # The reconnect driver emits only its final assertion summary.
        if path != QUEUE and not re.match(r'^(PASS|OK)\b', line):
            continue
        matches = [key for key, pattern in rules.items() if re.fullmatch(pattern, line)]
        if path == QUEUE and not matches:
            error = error or 'scenario_evidence_missing'
            continue
        # Never export an untrusted line, even on a successful process exit.
        rows.append((matches[0] if len(matches) == 1 else '<unknown>', 'passed'))
    if path == QUEUE and error:
        # A failed cleanup after the final log invalidates the entire journey.
        rows = [(name, 'failed') for name, _ in rows]
    return Evidence(code, len(rows), rows, error)
