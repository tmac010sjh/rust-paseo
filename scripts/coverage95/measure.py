"""LLVM Lines and true/false outcomes, keyed by production source coordinates."""

from dataclasses import dataclass, field
from pathlib import Path
import re
import tempfile

from common import ROOT, counts, require, run


@dataclass
class FileMap:
    lines: dict = field(default_factory=dict)
    outcomes: dict = field(default_factory=dict)
    folded: set = field(default_factory=set)


# llvm-cov JSON arrays also contain folded (non-instrumented) branches with
# 0,0 counters. The pinned LLVM's show view explicitly distinguishes these
# from real branches that are simply never executed. Never infer from regions.
LINE = re.compile(r'^\s*(\d+)\|\s*([^| ]*)\|')
BRANCH = re.compile(r'^  \|  Branch \((\d+):(\d+)\): \[(.*)\]$')


def hit(text):
    require(re.fullmatch(r'\d+(?:\.\d+)?[kMGTPE]?', text), 'unknown LLVM counter: ' + text[:15])
    return text != '0'


def parse_show(text, source, fixtures=()):
    files = {}
    current = None
    for row in text.splitlines():
        if row.startswith('/') and row.endswith(':'):
            path = Path(row[:-1]).resolve()
            require(path.is_relative_to(source) or path in fixtures, 'unexpected coverage file')
            require(path not in files, 'duplicate coverage file')
            current = files[path] = FileMap()
        elif match := LINE.match(row):
            require(current is not None, 'missing LLVM file header')
            if counter := match[2]:
                current.lines[int(match[1])] = hit(counter)
        elif match := BRANCH.match(row):
            require(current is not None, 'missing LLVM branch header')
            location = int(match[1]), int(match[2])
            if match[3] == 'Folded - Ignored':
                current.folded.add(location)
                continue
            sides = re.fullmatch(r'(?:True: (\S+)|Folded), (?:False: (\S+)|Folded)', match[3])
            require(sides and any(sides.groups()), 'branch counts unavailable')
            for side, value in zip(('true', 'false'), sides.groups()):
                if value is not None:
                    key = (*location, side)
                    current.outcomes[key] = hit(value) or current.outcomes.get(key, False)
        else:
            require(not row.strip(' -'), 'unexpected LLVM show format')
    # LLVM matches the raw src/../../../tests/... name but shows the resolved
    # header. Only test dep-info can authorize these external fixture paths.
    for path in fixtures:
        files.pop(path, None)
    require(files, 'empty LLVM export')
    return files


def show(tools, objects, source, profile=None, *, fixtures=()):
    require(objects and len(objects) == len(set(objects)), 'empty or duplicate objects')
    text = run(tools.cov, 'show', '--show-branches=count', '--show-instantiations=false',
               '--use-color=false', '--num-threads=2', f'--include-filename-regex=^{re.escape(str(source))}/',
               f'--instr-profile={profile}' if profile else '--empty-profile', objects[0],
               *(f'--object={p}' for p in objects[1:]), strict=True, timeout=600)
    return parse_show(text, source, fixtures)


def classify(build, directory):
    """Use rustc dep-info, not file names, to classify entire test-only modules."""
    source = build.source
    root = source.parent if source == ROOT / 'sdk/rust/src' else ROOT
    prod, tests, fixtures = set(), set(), set()
    markers = list(directory.glob('*.dep'))
    require(len(markers) == len(build.tests) + len(build.programs) + len(build.fixture_bins) + 1,
            'missing instrumentation receipt')
    for marker in markers:
        dep_info = Path(marker.read_text())
        require(dep_info.resolve().is_relative_to(directory.parent / 'cargo'), 'external dep-info')
        files = {(root / line[:-1]).resolve() for line in dep_info.read_text().splitlines()
                 if line.endswith('.rs:')}
        require(files, 'empty dep-info')
        group = tests if marker.name.endswith('.test.dep') else prod
        group.update(p for p in files if p.is_relative_to(source))
        external = {p for p in files if p.is_relative_to(ROOT / 'tests/fixtures')}
        require(not external or group is tests, 'production target uses a test fixture')
        fixtures.update(external)
    all_rs = set(source.rglob('*.rs'))
    require(prod and prod | tests == all_rs,
            'source missing from target inventory: ' + str(sorted(str(p.relative_to(source))
                                                                 for p in all_rs - prod - tests)))
    return prod, tests - prod, fixtures


def file_counts(prod, measured):
    require(prod.lines.keys() <= measured.lines.keys(), 'lost production lines')
    missing = [n for n in sorted(prod.lines) if not measured.lines[n]]
    locations = prod.folded | {key[:2] for key in prod.outcomes}
    require(prod.outcomes.keys() <= measured.outcomes.keys(), 'lost production outcomes')
    # A generic folded in the rlib can have real counters in an instantiated
    # executable. An entirely folded branch never enters the denominator.
    outcomes = {key: value for key, value in measured.outcomes.items() if key[:2] in locations}
    absent = [list(key) for key in sorted(outcomes) if not outcomes[key]]
    active = {key[:2] for key in outcomes}
    folded = locations - active
    # A branch can have exactly one real outcome. Only mark the opposite
    # side folded if no instantiation supplied its counter.
    partial = [[line, col, side] for line, col in sorted(active) for side in ('true', 'false')
               if (line, col, side) not in outcomes]
    return {'c0': counts(len(prod.lines) - len(missing), len(prod.lines)),
            'c1': counts(len(outcomes) - len(absent), len(outcomes)),
            'missing_lines': missing, 'missing_outcomes': absent,
            'folded_branches': sorted(folded), 'folded_outcomes': partial,
            'excluded_nonproduction_lines': sorted(measured.lines.keys() - prod.lines.keys())}


def rel(path):
    return str(path.relative_to(ROOT))


def summarize(tools, build, directory, profile):
    production, test_only, fixtures = classify(build, directory)
    with tempfile.TemporaryDirectory(dir=directory) as obj:
        # llvm-cov does not load Rust rlib metadata as ELF. Extract exactly
        # the archive named by Cargo, never scan the target for old objects.
        require(build.library.stat().st_mtime_ns <= profile.stat().st_mtime_ns, 'profile predates library')
        run('ar', 'xo', build.library, cwd=obj, strict=True)
        lib_objects = sorted(Path(obj).glob('*.o'))
        require(lib_objects, 'no production objects')
        objects = lib_objects + list(build.programs.values())
        mask = show(tools, objects, build.source)
        binary_hits = {}
        for name, binary in build.programs.items():
            binary_map = show(tools, [binary], build.source, profile)
            entry = binary_map.get(build.source / 'main.rs')
            require(entry and any(entry.lines.values()), f'no production binary hits: {name}')
            binary_hits[name] = counts(sum(entry.lines.values()), len(entry.lines))
        measured = show(tools, objects + list(build.tests.values()) + list(build.fixture_bins.values()),
                        build.source, profile, fixtures=fixtures)
    require(mask.keys() <= production and measured.keys() <= production | test_only,
            'unknown mapped source')
    files = {}
    unmapped = []
    for path in sorted(production):
        if path not in mask:
            # Re-export modules and the generated macro invocations have no
            # independent LLVM source regions; keep them visible in the audit.
            require(not re.search(r'\bfn \w+', path.read_text()) or
                    rel(path) == 'crates/paseo-protocol/src/generated.rs',
                    f'production source missing from LLVM: {rel(path)}')
            unmapped.append(rel(path))
            continue
        require(path in measured, f'no execution map for {rel(path)}')
        files[rel(path)] = file_counts(mask[path], measured[path])
    totals = {m: {part: sum(f[m][part] for f in files.values()) for part in ('covered', 'total')}
              for m in ('c0', 'c1')}
    require(totals['c0']['covered'], 'no production lines executed')
    return dict(totals, files=files, unmapped_sources=unmapped,
                test_only_sources=sorted(map(rel, test_only)), library=build.library.name,
                fixture_sources=sorted(map(rel, fixtures)),
                production_bins=sorted(build.programs), binary_main_lines=binary_hits,
                fixture_bins=sorted(build.fixture_bins))
