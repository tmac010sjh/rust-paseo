#!/usr/bin/env python3
"""Compare a frozen RSS handoff with local Git objects and saved release runs."""

import argparse
from dataclasses import dataclass
import json
from pathlib import Path
import re
import sys

sys.dont_write_bytecode = True
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from git_merge_map.merge_map import Git
from rss_evidence.series import count
from rss_ready.evidence import check_build, check_run, document, positive


RSS = 'rp-4f-daemon-rss'
BRANCH = 'pi-dev/' + RSS
ACTIONS = {'board': 'review_board', 'source': 'pin_source', 'handoff': 'refresh_handoff',
           'merge': 'verify_merge', 'build': 'verify_build', 'long_test': 'verify_long_test'}


@dataclass(frozen=True)
class Commit:
    oid: str
    tree: str
    timestamp: int


def pin(git, branch):
    ref = 'refs/heads/' + branch
    git.run('check-ref-format', ref)
    oid, = git.resolve([ref])
    tree, timestamp = git.run('log', '-1', '--no-show-signature', '--format=%T %ct', oid, '--').split()
    return Commit(oid, tree.decode('ascii'), int(timestamp))


def check_board(root, errors):
    board, _ = document(root, 'board', errors)
    if not board:
        return {}
    rows = board.get('subprojects')
    if not isinstance(rows, list) or not all(isinstance(r, dict) for r in rows):
        errors.append('invalid_board_rows')
        return {}
    matches = [r for r in rows if r.get('id') == RSS]
    if len(matches) != 1:
        errors.append('missing_or_duplicate_rss')
        return {}
    row = matches[0]
    if (row.get('branch') != BRANCH or row.get('status') != 'done' or row.get('blocked') is not False
            or not count(row.get('progress_pct')) or row['progress_pct'] != 100):
        errors.append('rss_not_done')
    status = row.get('last_verify_status')
    if not isinstance(status, str) or not re.fullmatch(r'✅ 通过(?:（[0-9]{2}:[0-5][0-9]:[0-5][0-9]）)?', status):
        errors.append('not_independently_verified')
    if not positive(row.get('round')) or not positive(row.get('verified_at')):
        errors.append('invalid_verification_record')
    return row


def check_handoff(root, row, source, errors):
    doc, digest = document(root, 'handoff', errors)
    if not doc:
        return
    if (doc.get('id') != RSS or doc.get('done') is not True or doc.get('blocked') is not False
            or not count(doc.get('progress_pct')) or doc['progress_pct'] != 100):
        errors.append('handoff_not_done')
    if row and row.get('handoff_sha256') != digest:
        errors.append('handoff_digest_mismatch')
    if not positive(doc.get('round')) or (row and doc['round'] != row.get('round')):
        errors.append('handoff_round_mismatch')
    if ((source and doc.get('source_commit') != source.oid)
            or (row and doc.get('source_commit') != row.get('verified_commit'))):
        errors.append('handoff_revision_mismatch')
    updated = doc.get('updated_at')
    if (not positive(updated) or (source and updated < source.timestamp)
            or (positive(row.get('verified_at')) and updated > row['verified_at'])):
        errors.append('stale_handoff')


def ancestor(git, earlier, later):
    return git.run('merge-base', '--all', earlier, later, allow_no_base=True).splitlines() == [earlier.encode()]


def check_merge(root, git, base, source, target, errors):
    doc, _ = document(root, 'merge', errors)
    if not source or not target:
        errors.append('unresolved_commits')
        return None
    if doc and (doc.get('base_commit'), doc.get('source_commit'), doc.get('target_commit')) != (
            base, source.oid, target.oid):
        errors.append('merge_revision_mismatch')
    try:
        if (len(base) != len(source.oid) or not re.fullmatch('[0-9a-f]+', base)
                or git.run('cat-file', '-t', base).strip() != b'commit'
                or not ancestor(git, base, source.oid)):
            errors.append('invalid_base')
            return None
        merged = ancestor(git, source.oid, target.oid)
        if not merged:
            errors.append('source_not_ancestor')
        # A merge parent can be present even if resolution discarded RSS work.
        # Compare every net path, not just the last commit or a claimed list.
        paths = git.name_set(base, source.oid)
        missing = paths & git.name_set(source.oid, target.oid)
        if not paths:
            errors.append('empty_delivery')
        elif missing:
            errors.append('partial_merge' if missing != paths else 'delivery_not_retained')
        return {'source_is_ancestor': merged, 'changed_paths': len(paths),
                'retained_paths': len(paths - missing)}
    except (OSError, ValueError):
        errors.append('history_unavailable')
        return None


def check(args):
    issues = {stage: [] for stage in ACTIONS}
    result = {'schema_version': 1, 'issues': issues, 'merge': None, 'rounds': [],
              'authorizes_task': False, 'acceptance': {'eligible': False, 'passed': False},
              'perf_gain': None, 'mem_reduction': None}
    root = args.snapshot
    try:
        valid_root = not root.is_symlink() and root.is_dir()
    except OSError:
        valid_root = False
    if not valid_root:
        issues['board'].append('invalid_snapshot')
        return dict(result, decision='review_board')
    row = check_board(root, issues['board'])
    git = source = target = None
    try:
        git = Git(args.repo)
        if git.shallow:
            issues['source'].append('shallow_history')
        else:
            source = pin(git, BRANCH)
    except (OSError, ValueError):
        issues['source'].append('source_unavailable')
    if source and row and row.get('verified_commit') != source.oid:
        issues['source'].append('unverified_source_tip')
    if source:
        if args.target == BRANCH:
            issues['merge'].append('target_is_source')
        else:
            try:
                target = pin(git, args.target)
            except (OSError, ValueError):
                issues['merge'].append('target_unavailable')
    check_handoff(root, row, source, issues['handoff'])
    result['merge'] = check_merge(root, git, args.base, source, target, issues['merge'])
    build = check_build(root, source, target, issues['build'])
    result['rounds'] = check_run(root, *build, issues['long_test'])
    result['decision'] = next((action for key, action in ACTIONS.items() if issues[key]), 'cpu_review_only')
    return result


class ArchiveParser(argparse.ArgumentParser):
    def error(self, message):
        # argparse's default errors may echo raw arguments.
        self.exit(2, 'invalid arguments; use --help\n')


def explicit_path(value):
    if not value:
        raise ValueError('empty path')  # Path('') would silently use the current directory.
    return Path(value)


def main():
    parser = ArchiveParser(description=__doc__, allow_abbrev=False)
    parser.add_argument('--snapshot', type=explicit_path, required=True)
    parser.add_argument('--repo', type=explicit_path, required=True)
    parser.add_argument('--base', required=True)
    parser.add_argument('--target', required=True, help='local integration branch (short name)')
    result = check(parser.parse_args())
    print(json.dumps(result, allow_nan=False))
    return 0 if result['decision'] == 'cpu_review_only' else 1


if __name__ == '__main__':
    sys.exit(main())
