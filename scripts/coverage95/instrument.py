#!/usr/bin/env python3
"""Cargo workspace wrapper: instrument just this package, not its dependencies."""

import os
from pathlib import Path
import sys

from common import FLAGS


args = sys.argv[1:]
env = os.environ
if env.get('CARGO_PKG_NAME') == env['COVERAGE_PACKAGE'] and '--crate-name' in args:
    name = args[args.index('--crate-name') + 1]
    # Permit the single unstable instrumentation option for this rustc child only.
    env['RUSTC_BOOTSTRAP'] = name
    args.extend(FLAGS)
    # Continuous counters are required for tests that deliberately lower
    # RLIMIT_FSIZE in a disposable child.  Runtime counter relocation lets
    # LLVM mmap the profile before that test changes its own limit, keeping
    # the child's real production hit without accepting a truncated profraw.
    args.append('-Cllvm-args=-runtime-counter-relocation')
    args.append('-Ccodegen-units=16')
    kind = 'test' if '--test' in args else args[args.index('--crate-type') + 1]
    if kind in ('lib', 'bin', 'test'):
        out = Path(args[args.index('--out-dir') + 1])
        # Cargo may omit the hash suffix on a named production binary.
        suffix = next((arg.split('=', 1)[1] for arg in args if arg.startswith('extra-filename=')), '')
        marker = Path(env['COVERAGE_DIR']) / f'{name}{suffix}.{kind}.dep'
        with marker.open('x') as f:
            f.write(str(out / f'{name}{suffix}.d'))
    if kind in ('bin', 'test'):
        # Some integration tests env_clear() and delete their cwd. Give those
        # children a run-specific default instead of losing default_*.profraw.
        args.extend(['-Clink-arg=' + str(Path(env['COVERAGE_DIR']) / 'filename.o'),
                     '-Clink-arg=-Wl,--defsym=__llvm_profile_filename=cov_output'])

os.execv(args[0], args)
