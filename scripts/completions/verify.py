#!/usr/bin/env python3
"""Check the branch's real CLI help, static outputs and shell completions."""

import difflib
import os
import pty
import select
import shlex
import shutil
import signal
import subprocess
import tempfile
import time
from pathlib import Path

from generate import HERE, NAME, discover, render

ROOT = HERE.parents[1]


def from_worktree(cli):
    # `cargo test` in a sibling can replace the binary without refreshing
    # the top-level .d file. A stale .d must not vouch for that executable.
    dep = cli.with_suffix(".d")
    try:
        built = cli.stat().st_mtime_ns
        if dep.stat().st_mtime_ns < built:
            return False
        sources = [Path(s) for s in shlex.split(dep.read_text())[1:]]
        if ROOT / "crates/paseo-cli/src/args.rs" not in sources:
            return False
        inputs = [*sources, ROOT / "Cargo.toml", ROOT / "Cargo.lock",
                  *(ROOT / "crates").glob("*/Cargo.toml")]
        return all(p.stat().st_mtime_ns <= built for p in inputs)
    except FileNotFoundError:
        return False


def current_cli():
    # Cache a single executable, never the help output. Shared-dev can be
    # replaced by other branches even between two consecutive verifications.
    cache = HERE / ".cache" / NAME
    if from_worktree(cache):
        return cache

    # Queue scripts are local infrastructure and aren't tracked in worktrees.
    git_dir = subprocess.check_output(
        ["git", "rev-parse", "--path-format=absolute", "--git-common-dir"], cwd=ROOT, text=True,
    )
    shared = Path(git_dir.strip()).parent
    queue = shared / "scripts/cargo-queued"
    target = shared / "target/shared-dev"
    cli = target / "debug" / NAME

    if not from_worktree(cli):
        env = dict(os.environ, CARGO_INCREMENTAL="1", CARGO_TARGET_DIR=str(target),
                   RUST_PASEO_ISOLATE_HEAVY_WORKTREES="0")
        subprocess.run([queue, "build", "--locked", "--offline", "-p", "paseo-cli", "--bin", NAME],
                       check=True, cwd=ROOT, env=env)
    # Copy both files with timestamps intact; publish only complete copies.
    cache.parent.mkdir(mode=0o700, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=cache.parent) as tmp:
        snapshot = Path(tmp) / NAME
        before = cli.stat()
        shutil.copy2(cli, snapshot)
        shutil.copy2(cli.with_suffix(".d"), snapshot.with_suffix(".d"))
        if not os.path.samestat(cli.stat(), before) or not from_worktree(snapshot):
            raise RuntimeError("shared-dev does not contain this worktree's CLI; retry the queued build")
        snapshot.replace(cache)
        snapshot.with_suffix(".d").replace(cache.with_suffix(".d"))
    return cache


def compare(tree):
    for name, expected in render(tree).items():
        actual = (HERE / name).read_bytes()
        if actual != expected.encode():
            diff = difflib.unified_diff(actual.decode().splitlines(True), expected.splitlines(True),
                                        fromfile=name, tofile=f"regenerated/{name}", n=2)
            raise AssertionError(f"completion drift in {name}:\n{''.join(diff)[:3000]}")
    print(f"PASS real --help: {len(tree['commands'])} pages, coverage and all three files match")


# A single unambiguous Tab must insert exactly this text (or do nothing).
# Cases are editor buffers only: never send Enter on any rust-paseo line.
TABS = [
    ("dae", "daemon"),
    ("agent se", "agent send"),
    ("terminal send-k", "terminal send-keys"),
    ("terminal capture --scrollb", "terminal capture --scrollback"),
    ("script star", "script start"),
    ("daemon set-p", "daemon set-password"),
    ("help workspace ar", "help workspace archive"),
    ("daemon help set-p", "daemon help set-password"),
    ("-q agent lo", "-q agent logs"),
    ("--host agent project cr", "--host agent project create"),
    ("--host=daemon agent ls --th", "--host=daemon agent ls --thinking"),
    ("agent run --env KEY=VALUE --pro", "agent run --env KEY=VALUE --provider"),
    ("agent run --env=KEY=VALUE --worktree-s", "agent run --env=KEY=VALUE --worktree-slug"),
    ("agent send id --prompt=daemon --be", "agent send id --prompt=daemon --behavior"),
    ("host update id --replace-i", "host update id --replace-identity"),
    ("workspace ls --ba", "workspace ls --background"),
    ("daemon stop --keep", "daemon stop --keep-terminals"),
    ("daemon set-password --r", "daemon set-password --remove"),
    ("doctor --off", "doctor --offline"),
    ("--format json host up", "--format json host update"),
    ("agent --quiet run --worktree-m", "agent --quiet run --worktree-mode"),
    ("agent send id --no-h", "agent send id --no-headers"),
    ("agent run --new-workspace w", "agent run --new-workspace worktree"),
    ("send id --behavior st", "send id --behavior steer"),
    ("run --worktree-mode=checkout-p", "run --worktree-mode=checkout-pr"),
    ("--format=j", "--format=json"),
    ("-o y", "-o yaml"),
    ("onboard --voice di", "onboard --voice disable"),
    ("-oj", "-ojson"),
    ("-o=j", "-o=json"),
    ("-oyaml ag", "-oyaml agent"),
    ("agent --format=json lo", "agent --format=json logs"),
    ("--host daemon:port hos", "--host daemon:port host"),
    ("--home fold", r"--home folder\ one"),
    ("--home=./fold", r"--home=./folder\ one"),
    ('daemon --home "folder one" set-p', 'daemon --home "folder one" set-password'),
    (r"agent import --cwd space\ \ g", r"agent import --cwd space\ \ gap"),
    (r"agent import --cwd docs\ 资", r"agent import --cwd docs\ 资料"),
    (r"--home docs\ 资料 dae", r"--home docs\ 资料 daemon"),
    (r"agent --home folder\ one se", r"agent --home folder\ one send"),
    ("run --cwd=fold", r"run --cwd=folder\ one"),
    ('run --image "pro', 'run --image "prompt file"'),
    (r"project create folder\ o", r"project create folder\ one"),
    (r"run --cwd folder\ o", r"run --cwd folder\ one"),
    (r"--home=folder\ one/inn", r"--home=folder\ one/inner\ dir"),
    (r"run --image folder\ one/pic", r"run --image folder\ one/picture\ file"),
    ("agent send id --prompt-file pro", r"agent send id --prompt-file prompt\ file"),
    ("run --image pro", r"run --image prompt\ file"),
    ("run --output-schema pro", r"run --output-schema prompt\ file"),
    ("project create pro", None),
    ("--home pro", None),
    ("-- --no-h", None),
    ("--format -- --no-h", None),
    ("run -- --worktree-m", None),
    ("daemon stop --foreground", None),
    ("agent logs --fil", "agent logs --filter"),
    ("agent send --x=run --no-h", None),
    ("--format --no-h", None),
    ("help daemon --no-h", None),
    ("agent --unknown run --worktree-m", None),
    ("agent --fake", None),
    ("agent --no-headers=true --no-h", None),
    ("agent logs id another --no-h", None),
    ("bogus --no-h", None),
    ("run --provider dae", None),
]


def read_until(fd, marker):
    deadline = time.monotonic() + 20
    data = b""
    while marker not in data:
        left = deadline - time.monotonic()
        if left <= 0 or not select.select([fd], [], [], left)[0]:
            raise TimeoutError(f"waiting for {marker!r}: {data[-600:]!r}")
        chunk = os.read(fd, 4096)
        if not chunk:
            raise RuntimeError(f"unexpected shell exit: {data[-600:]!r}")
        data += chunk
    return data


def tabs(shell, exe, cwd, env, edits):
    # Bind Ctrl-] to report and clear Readline/ZLE's *actual* edited buffer.
    # An empty PATH and temporary HOME keep the CLI and user files out of play.
    if shell == "bash":
        args = [exe, "--noprofile", "--norc", "-i"]
        init = r'''source "$DIR/rust-paseo.bash" && complete -p rust-paseo || exit 1
_capture() { printf '\n<result>%s</result>\n' "$READLINE_LINE"; READLINE_LINE=; READLINE_POINT=0; }
bind -x '"\C-]":_capture'
'''
    else:
        args = [exe, "-f", "-i"]
        init = r'''fpath=("$DIR" $fpath)
autoload -Uz compinit; compinit -D -u || exit 1
[[ $_comps[rust-paseo] == _rust-paseo ]] || exit 1
_capture() { printf '\n<result>%s</result>\n' "$BUFFER"; BUFFER=; CURSOR=0; zle reset-prompt; }
zle -N _capture; bindkey '^]' _capture
'''
    pid, fd = pty.fork()
    if pid == 0:
        os.chdir(cwd)
        os.execve(exe, args, env)
    try:
        os.write(fd, (init + "printf 'ready-%s\\n' tab\n").encode())
        read_until(fd, b"ready-tab")
        for line, expected in edits:
            os.write(fd, f"{NAME} {line}\t\x1d".encode())
            output = read_until(fd, b"</result>")
            got = output.split(b"<result>")[-1].split(b"</result>")[0].decode().rstrip(" /")
            if got != f"{NAME} {expected or line}":
                raise AssertionError(f"{shell} Tab {line!r}: got {got!r}, "
                                     f"expected {expected or line!r}; {output[-500:]!r}")
    finally:
        os.close(fd)
        os.kill(pid, signal.SIGKILL)
        os.waitpid(pid, 0)
    print(f"PASS {shell}: {len(edits)} interactive Tab edits")


def fish(exe, cwd, env):
    for line, expected in TABS:
        result = subprocess.run([exe, "--no-config", "-c",
                                 'source "$DIR/rust-paseo.fish"; complete -C "$argv[1]"',
                                 f"{NAME} {line}"], cwd=cwd, env=env, text=True,
                                capture_output=True, timeout=10)
        if result.stderr or result.returncode not in (0, 1):
            raise RuntimeError(f"fish {line}: {result.stderr}")
        got = [x.split("\t")[0].rstrip("/") for x in result.stdout.splitlines()]
        want = [shlex.split(expected)[-1]] if expected else []
        if got != want:
            raise AssertionError(f"fish {line!r}: got {got!r}, expected {want!r}")
    print(f"PASS fish: {len(TABS)} complete -C cases")


def candidate_sets(tree):
    """Build expectations directly from help, independent of shell rendering."""
    cases = []
    for command, node in tree["commands"].items():
        if node["commands"]:
            cases.append((command, [""], node["commands"]))
        flags = []
        for name, spec in (tree["global_options"] | node["options"]).items():
            for key in [name] + ([spec["short"]] if "short" in spec else []):
                flags.append(key)
                if spec["kind"] == "enum":
                    cases.append((command, [key, ""], spec["choices"]))
        cases.append((command, ["-"], flags))
    return cases


def tab_cases(cases):
    # Probe every page through the interactive editor, not only the resolver.
    # Drop one character when exactly one candidate can restore it with Tab.
    edits = TABS.copy()
    for command, tail, words in cases:
        for word in words:
            if len(word) < 3 or sum(w.startswith(word[:-1]) for w in words) != 1:
                continue
            line = " ".join([*command.split()[1:], *tail[:-1], word])
            edits.append((line[:-1], line))
    return edits


def coverage(shell, cases, exe, cwd, env):
    """Check complete candidate sets, including absence of sibling flags."""
    if shell == "fish":
        script = '''source "$DIR/rust-paseo.fish"; or exit 1
for line in $argv
    string join " " -- (complete -C "$line")
end
'''
        lines = [" ".join([cmd, *tail]) for cmd, tail, _ in cases]
        args = [exe, "--no-config", "-c", script, *lines]
        script = None
    else:
        args = [exe, "--noprofile", "--norc"]
        script = r'''source "$DIR/rust-paseo.bash" || exit 1
probe() {
    COMP_WORDS=("$@")
    COMP_CWORD=$(($# - 1))
    _rust_paseo
    printf '%s\n' "${COMPREPLY[*]}"
}
'''
        script += "".join(f"probe {shlex.join(cmd.split() + tail)}\n" for cmd, tail, _ in cases)
    result = subprocess.run(args, cwd=cwd, env=env, input=script,
                            capture_output=True, text=True, check=True, timeout=20)
    if result.stderr:
        raise RuntimeError(result.stderr)
    for (cmd, tail, expected), line in zip(cases, result.stdout.splitlines(), strict=True):
        if sorted(line.split()) != sorted(expected):
            raise AssertionError(f"{cmd} {tail}: got {line!r}, expected {expected!r}")
    print(f"PASS {shell}: {len(cases)} exact command, option and enum candidate sets")


def check_shells(cwd, tree):
    (cwd / "folder one" / "inner dir").mkdir(parents=True)
    (cwd / "folder one" / "picture file").touch()
    (cwd / "prompt file").touch()
    (cwd / "space  gap").mkdir()
    (cwd / "docs 资料").mkdir()
    # These would pollute directory-only or disabled completions on fallback.
    (cwd / "folder file").touch()
    (cwd / "--fake-file").touch()
    (cwd / "--no-header-file").touch()
    env = dict(HOME=str(cwd), PATH=str(cwd / "empty"), DIR=str(HERE), LC_ALL="C.UTF-8",
               TERM="xterm", INPUTRC="/dev/null", HISTFILE="/dev/null")
    cases = candidate_sets(tree)
    edits = tab_cases(cases)
    for shell in ("bash", "zsh", "fish"):
        exe = shutil.which(shell)
        if not exe:
            if shell == "bash":
                raise RuntimeError("Bash is required")
            print(f"SKIP {shell}: not installed (未测)")
            continue
        if shell in ("bash", "fish"):
            coverage(shell, cases, exe, cwd, env)
        if shell == "fish":
            fish(exe, cwd, env)
        else:
            tabs(shell, exe, cwd, env, edits)


def main():
    tree = discover(current_cli())
    compare(tree)
    with tempfile.TemporaryDirectory(prefix="paseo-completions-") as tmp:
        check_shells(Path(tmp), tree)


if __name__ == "__main__":
    main()
