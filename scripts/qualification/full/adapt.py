"""Run legacy Python drivers with isolated fixtures and per-case evidence."""
import asyncio
import importlib.util
import os
from pathlib import Path
import subprocess
import sys


def readonly(path, cli):
    # Only the foreground daemon created here may supply discovery or credentials.
    sys.path[:0] = ['scripts/metrics_contract', 'scripts/product_cases/common']
    from verify import daemon
    from stored_agents import full_id, seed

    work = Path(os.environ['HOME'])
    home, project = work / 'source', work / 'project'
    home.mkdir(mode=0o700)
    project.mkdir()
    seed(home, project)
    with daemon(cli, home):
        return subprocess.run(['node', path, cli, home, full_id('a000001')], timeout=90).returncode


def shell_context(driver, args):
    # The driver exits on its first editor error. Preserve its actual failing
    # check while allowing independent shells to exercise the same contexts.
    failures = []

    def collect(action, fixed=None):
        def run(*values):
            name = fixed or values[0]
            try:
                return action(*values)
            except Exception as error:
                failures.append(error)
                print('FAIL shell-context ' + name, flush=True)
        return run

    driver.check_editor = collect(driver.check_editor)
    driver.check_fish = collect(driver.check_fish, 'fish')
    sys.argv.extend(args)
    status = driver.main()
    if failures:
        raise failures[0]
    return status


def peer_turns(driver):
    # Keep the driver's loop and RNG intact. Record a pass only after all
    # peers for this case have exited and the session check has completed.
    run_case = driver.run_case

    async def observed(phase, finish, rng):
        try:
            turns = await run_case(phase, finish, rng)
        except Exception:
            print(f'peer-turn {phase}/{finish} failed', flush=True)
            raise
        print(f'peer-turn {phase}/{finish} passed', flush=True)
        return turns

    driver.run_case = observed
    return asyncio.run(driver.verify(6106))


def async_replay(cases, harness, env):
    # The historical checker owns these names. A substring filter also picks
    # up newer async_lifetime modules with different observations. The full
    # workspace sweep still covers those tests in their native shards.
    names = {'daemon': [], 'providers': []}
    for name, _, _ in cases.values():
        crate = 'providers' if name.startswith('session::async_lifetime::') else 'daemon'
        names[crate].append(name)
    chunks = []
    for crate, selected in names.items():
        if not selected:
            raise ValueError('empty_async_lifetime_selection')
        binary = harness / f'rust:paseo-{crate}:lib:paseo_{crate}'
        chunks.append(subprocess.run(
            [binary, '--exact', '--test-threads=1', '--nocapture', *selected],
            env=env, check=True, timeout=240, stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT, text=True).stdout)
    return '\n'.join(chunks)


def main():
    path, debug, harness = map(Path, sys.argv[1:4])
    args = sys.argv[4:]
    if path.name == 'test_logs_timeline_readonly.mjs':
        return readonly(path, debug / 'rust-paseo')
    sys.path.insert(0, str(path.resolve().parent))
    sys.argv = [str(path)]
    spec = importlib.util.spec_from_file_location('driver', path)
    driver = importlib.util.module_from_spec(spec)
    sys.modules['driver'] = driver
    spec.loader.exec_module(driver)
    cli = debug / 'rust-paseo'
    tui = debug / 'examples/paseo_tui'
    kind = path.parent.name
    if kind in ('tui', 'tui_resize'):
        driver.programs = lambda: (cli, tui)
    elif kind == 'metrics_contract':
        # The original debug_cli also creates the parent for the private
        # hard link used across both daemon starts. Retain that setup only.
        driver.require(not driver.CACHE.is_symlink(), 'cache_directory')
        driver.CACHE.mkdir(mode=0o700, exist_ok=True)
        driver.debug_cli = lambda: cli
    elif kind == 'completions':
        driver.current_cli = lambda: cli
    elif kind == 'shell_context':
        return shell_context(driver, args)
    elif kind == 'peer_turns':
        return peer_turns(driver)
    elif kind == 'io_recovery':
        driver.build = lambda directory: harness / 'rust:paseo-storage:lib:paseo_storage'
    elif kind == 'async_lifetime':
        driver.replay = lambda env: async_replay(driver.CASES, harness, env)
    else:
        raise ValueError('unreviewed_driver')
    return driver.main()


if __name__ == '__main__':
    sys.exit(main())
