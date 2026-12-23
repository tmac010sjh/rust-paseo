"""Read only the fixed offline archive, never paths supplied by a JSON document."""

import hashlib
import stat

from rss_evidence import audit
from rss_evidence.series import Invalid, MAX_LINE, MAX_SAMPLES, count, decode, require


META_LIMIT = 1024 * 1024


def positive(value):
    return count(value) and value > 0


def regular(path, label):
    try:
        info = path.lstat()
    except FileNotFoundError:
        raise Invalid('missing_' + label) from None
    require(stat.S_ISREG(info.st_mode) and info.st_size > 0, 'invalid_' + label)
    return info


def document(root, name, errors, limit=META_LIMIT):
    """Decode and fingerprint the same bytes. Names come only from this tool."""
    with audit.collect(errors):
        path = root / (name + '.json')
        require(regular(path, name).st_size <= limit, name + '_limit')
        with path.open('rb') as stream:
            data = stream.read(limit + 1)
        require(len(data) <= limit, name + '_limit')
        obj = decode(data)
        require(isinstance(obj, dict) and count(obj.get('schema_version'))
                and obj['schema_version'] == 1, name + '_schema')
        return obj, hashlib.sha256(data).hexdigest()
    return {}, None


def check_build(root, source, target, errors):
    build, digest = document(root, 'build', errors)
    built_at = build.get('built_at')
    if build:
        if build.get('profile') != 'release' or build.get('dirty') is not False:
            errors.append('not_clean_release')
        if target and (build.get('source_commit'), build.get('tree')) != (target.oid, target.tree):
            errors.append('wrong_build_revision')
        if not positive(built_at):
            errors.append('invalid_build_time')
        elif any(c and c.timestamp > built_at for c in (source, target)):
            errors.append('build_before_commit')

    # Use bytes from the archive, not the manifest's assertions, as audit anchors.
    hashes = []
    for name in ('daemon', 'cli', 'peer'):
        with audit.collect(errors):
            path = root / name
            info = regular(path, name)
            if name != 'peer':
                mtime = info.st_mtime_ns // 1_000_000_000
                if any(c and c.timestamp > mtime for c in (source, target)):
                    errors.append(name + '_before_commit')
                if positive(built_at) and mtime > built_at:
                    errors.append(name + '_after_build')
            hashes.append(audit.sha256(path))
    anchors = tuple(hashes) if len(hashes) == 3 else None
    if build and anchors:
        expected = {'paseo-daemon': anchors[0], 'rust-paseo': anchors[1]}
        if build.get('release_artifacts_sha256') != expected or build.get('peer_sha256') != anchors[2]:
            errors.append('build_fingerprint_mismatch')
    return digest, built_at, anchors


def check_run(root, build_digest, built_at, anchors, errors):
    run, _ = document(root, 'run', errors)
    if run:
        if not build_digest or run.get('build_sha256') != build_digest:
            errors.append('run_build_mismatch')
        if not positive(run.get('started_at')):
            errors.append('invalid_run_time')
        elif positive(built_at) and run['started_at'] < built_at:
            errors.append('run_before_build')

    report, digest = document(root, 'report', errors, audit.MAX_REPORT)
    if not report:
        return []
    if run and run.get('report_sha256') != digest:
        errors.append('report_digest_mismatch')
    rows = report.get('results')
    if not isinstance(rows, list) or len(rows) > 20:
        errors.append('invalid_rounds')
        return []
    if len(rows) < 3:
        errors.append('insufficient_rounds')
        return []

    # Inspect the entire report, never a caller-selected subset. Check file types
    # before letting the existing replay code open any of the derived filenames.
    hashes = []
    for index in range(1, len(rows) + 1):
        path = root / f'rss-round-{index}.jsonl'
        with audit.collect(errors):
            require(regular(path, f'series_{index}').st_size <= MAX_LINE * MAX_SAMPLES,
                    'series_limit')
            hashes.append(audit.sha256(path))
    if len(hashes) != len(rows):
        return []
    if run and run.get('series_sha256') != hashes:
        errors.append('series_digest_mismatch')

    result = {'errors': errors, 'rounds': []}
    with audit.collect(errors):
        audit.inspect_rounds(report, root / 'rss.jsonl', anchors, result)
    rounds = [{'round': r['round'], 'errors': r['errors']} for r in result['rounds']]
    if len(rounds) != len(rows) or any(r['errors'] for r in rounds):
        errors.append('round_failed')
    return rounds
