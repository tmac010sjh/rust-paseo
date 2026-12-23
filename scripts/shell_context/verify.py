#!/usr/bin/env python3
"""Offline completion checks against a supplied CLI, not the generator's tables."""

import argparse
from dataclasses import dataclass, field
import os
from pathlib import Path
import pty
import re
import select
import shutil
import signal
import subprocess
import tempfile
import time

HERE = Path(__file__).resolve().parent


@dataclass
class Page:
    children: list[str] = field(default_factory=list)
    options: dict[str, str | None] = field(default_factory=dict)
    enums: dict[str, list[str]] = field(default_factory=dict)
    arguments: list[str] = field(default_factory=list)


def parse_help(owner, text):
    """Read each page on its own, including its actual inherited short flags."""
    command = ("rust-paseo " + owner).rstrip()
    if f"Usage: {command} [OPTIONS]" not in text:
        raise ValueError(f"missing usage for {command}")
    page = Page()
    section = None
    for line in text.splitlines():
        if not line.startswith(" "):
            section = line
            continue
        if section == "Commands:":
            child = line.split()[0]
            if not re.fullmatch(r"[a-z][a-z0-9-]*", child) or child in page.children:
                raise ValueError(f"{command}: unexpected command {line!r}")
            page.children.append(child)
        elif section == "Arguments:":
            page.arguments.append(line.split()[0])
        elif section == "Options:":
            match = re.fullmatch(r" +(?:(-\w), )?(--[a-z0-9-]+)(?: <(\w+)>)?(?:  +.*)?", line)
            if not match:
                raise ValueError(f"{command}: unparsed option {line!r}")
            short, name, value = match.groups()
            for key in (name, short):
                if key:
                    if key in page.options:
                        raise ValueError(f"{command}: duplicate {key}")
                    page.options[key] = value
            if "[possible values:" in line:
                choices = re.search(r"\[possible values: ([\w-]+(?:, [\w-]+)*)\]", line)
                if not choices or not value:
                    raise ValueError(f"{command}: unparsed choices {line!r}")
                page.enums[name] = choices[1].split(", ")
    if "--help" not in page.options or ("<COMMAND>" in text and not page.children):
        raise ValueError(f"incomplete help for {command}")
    return page


def discover(cli, home, env):
    tree = {}
    pending = [""]
    original = cli.stat()
    while pending:
        owner = pending.pop()
        result = subprocess.run([cli, "--home", home / "cli", *owner.split(), "--help"],
                                cwd=home, env=env, capture_output=True, text=True,
                                check=True, timeout=10)
        page = tree[owner] = parse_help(owner, result.stdout)
        # Clap's synthetic 'help' is a candidate but has no page of its own.
        pending.extend((owner + " " + child).strip() for child in page.children if child != "help")
    current = cli.stat()
    if original.st_ino != current.st_ino or original.st_mtime_ns != current.st_mtime_ns:
        raise RuntimeError("CLI changed while reading help; retry with a fixed executable")
    return tree


@dataclass
class Case:
    owner: str
    left: str          # untouched part before the replacement (including any '=')
    typed: str
    right: str         # already present text after the cursor
    matches: list[str]
    directory: bool = False

    def edit(self):
        """One Tab extends to the longest common prefix; preserve BOTH sides."""
        word = self.typed
        if self.matches:
            common = os.path.commonprefix(self.matches)
            if word.startswith('"'):
                word = '"' + common + '"'
            else:
                word = common.replace(" ", r"\ ")
            if len(self.matches) == 1:
                word += "/" if self.directory else ("" if self.right else " ")
        return self.left + word, self.right

    def __str__(self):
        return f"{self.owner or 'root'}: {self.left}{self.typed}|{self.right}"


def probe(owner, before, typed, vocabulary, right="", directory=False):
    prefix = typed.removeprefix('"').replace(r"\ ", " ")
    return Case(owner, "rust-paseo " + before, typed, right,
                sorted(x for x in vocabulary if x.startswith(prefix)), directory)


def contexts(tree, cwd):
    for owner, page in tree.items():
        # 'daemon' is a command as well as a perfectly good --host value.
        before = ('--host daemon --home "work area" ' + owner).rstrip() + " "
        yield probe(owner, before, "-", page.options)
        if page.children:
            yield probe(owner, before, "", page.children)
        for key, choices in page.enums.items():
            yield probe(owner, before + key + "=", "", choices)
            yield probe(owner, before + key + " ", choices[0][0], choices, " --quiet")

    # The owner is explicit, independent of the shell resolver. In particular
    # the token to the RIGHT of the cursor must not select a different node.
    for owner, before, typed, right in [
        ("", "--host=agent ", "da", " stop --force"),
        ("agent", r"--home work\ area --format=json agent ", "se", " id --behavior steer"),
        ("agent", "--host daemon:port agent --quiet ", "l", " --no-headers"),
        ("daemon", "--host agent daemon ", "st", " --timeout 5"),
        ("workspace", "-q workspace ", "ar", " id --"),
        ("project", "--format yaml project ", "cr", " work"),
    ]:
        yield probe(owner, before, typed, tree[owner].children, right)

    for owner, before, typed, right in [
        ("agent run", "agent run --env=KEY=send ", "--worktree-", " --quiet"),
        ("agent send", "agent send id --prompt=run ", "--be", " steer -- --model"),
        ("agent send", "agent send run ", "--worktree-", " --quiet"),
        ("agent run", "agent run --workspace agent ", "--be", " --quiet"),
        ("host update", "--host host host update id --label agent ", "--rep", ""),
    ]:
        yield probe(owner, before, typed, tree[owner].options, right)

    # Same verb, different namespaces; shared long names need not share aliases.
    for owner in ("agent ls", "workspace ls", "project ls", "host ls", "agent stop",
                  "daemon stop", "agent run", "agent send"):
        for typed in ("--", "-a", "-d"):
            yield probe(owner, "--format=yaml " + owner + " ", typed, tree[owner].options, " --quiet")

    for owner, key, typed, right in [
        ("", "--format", "j", " agent ls --global"),
        ("agent send", "--behavior", "st", " -- --no-wait"),
        ("agent run", "--worktree-mode", "c", " --quiet"),
        ("agent run", "--new-workspace", "w", ""),
    ]:
        yield probe(owner, (owner + " " + key + "=").lstrip(), typed, tree[owner].enums[key], right)

    for before, typed in [("-- ", "ag"), ("agent -- ", "se"), ("agent run -- ", "--work"),
                          ("agent send id -- ", "--be"), ("--format -- ", "--no-h")]:
        yield probe("after --", before, typed, [], " --quiet")

    # Help identifies the arguments; file vs directory is a CLI convention.
    if "<PATH>" not in tree["project create"].arguments:
        raise ValueError("missing project create <PATH>")
    for owner, key, separator, typed, right in [
        ("", "--home", "=", r"work\ a", " agent ls"),
        ("agent run", "--cwd", " ", r"work\ area/in", " --quiet"),
        ("agent run", "--cwd", "=", r"work\ arc", ""),
        ("project create", "", "", "wor", ""),
        ("agent run", "--image", "=", r"work\ area/data", " --json"),
        ("agent send", "--prompt-file", " ", '"work area/dat', ""),
    ]:
        kind = tree[owner].options[key] if key else "PATH"
        if kind not in ("PATH", "HOME", "CWD", "IMAGE", "PROMPT_FILE"):
            raise ValueError(f"unrecognized path type {kind}")
        directory = kind in ("HOME", "CWD", "PATH")
        paths = [str(p.relative_to(cwd)) for p in cwd.rglob("*") if not directory or p.is_dir()]
        # A glob completion only visits the current directory component.
        paths = [p for p in paths if p.count("/") == typed.count("/")]
        yield probe(owner, (owner + " " + key + separator).lstrip(), typed, paths, right, directory)


def read_report(fd, context):
    # Use framed fields rather than interpreting echoed keystrokes/ANSI output.
    deadline = time.monotonic() + 10
    data = bytearray()
    while b"\x1f" not in data:
        remaining = deadline - time.monotonic()
        if remaining <= 0 or not select.select([fd], [], [], remaining)[0]:
            raise TimeoutError(f"{context}: no editor report: {data[-300:]!r}")
        try:
            chunk = os.read(fd, 4096)
        except OSError as exc:
            raise RuntimeError(f"{context}: PTY read failed: {data[-300:]!r}") from exc
        if not chunk:
            raise RuntimeError(f"{context}: shell exited before reporting")
        data.extend(chunk)
    return data.split(b"\x1e")[-1].split(b"\x00\x1f")[0].decode().split("\0")


def check_editor(shell, exe, cwd, env, cases):
    flags = ["--noprofile", "--norc"] if shell == "bash" else ["-f"]
    pid, fd = pty.fork()
    if pid == 0:
        try:
            os.chdir(cwd)
            os.execve(exe, [exe, *flags, "-i"], env)
        finally:
            os._exit(1)
    try:
        os.write(fd, f'source "$PROBES/capture.{shell}"\n'.encode())
        if read_report(fd, f"load {shell}") != ["ready"]:
            raise RuntimeError(f"{shell} completion did not load")
        for case in cases:
            before = case.left + case.typed
            line = before + case.right
            # Type the full buffer, move back, Tab, report+clear. No Enter.
            os.write(fd, (line + "\x02" * len(case.right) + "\t\x1d").encode())
            edited, cursor, *observed = read_report(fd, f"{shell} {case}")
            wanted = [line, str(len(before)), *case.matches]
            if shell == "bash" and observed[:2] + sorted(observed[2:]) != wanted:
                raise AssertionError(f"bash context/candidates {case}\nexpected {wanted}\ngot {observed}")
            left, right = case.edit()
            points = {len(left)}
            # ZLE may advance over the existing separator, not consume or duplicate it.
            if shell == "zsh" and right.startswith(" ") and len(case.matches) == 1:
                points.add(len(left) + 1)
            if edited != left + right or int(cursor) not in points:
                raise AssertionError(f"{shell} Tab {case}\nexpected {left!r}|{right!r}\ngot {edited!r} @{cursor}")
    finally:
        os.close(fd)
        os.kill(pid, signal.SIGKILL)
        os.waitpid(pid, 0)
    detail = " + exact candidates" if shell == "bash" else ""
    print(f"PASS {shell}: {len(cases)} real Tab edits{detail}, "
          f"{sum(bool(c.right) for c in cases)} mid-line, {sum(not c.matches for c in cases)} negative")


def check_fish(exe, cwd, env, cases):
    # complete -C accepts the input up to the cursor, returning whole tokens
    # (including '--key='). It does not expose an edited right-hand buffer.
    script = r'''
source "$COMPLETIONS/rust-paseo.fish"; or exit 1
for line in $argv
    complete -C "$line"
    printf '\x1e'
end
'''
    result = subprocess.run([exe, "--no-config", "-c", script, *(c.left + c.typed for c in cases)],
                            env=env, cwd=cwd, capture_output=True, text=True, check=True, timeout=30)
    if result.stderr or not result.stdout.endswith("\x1e"):
        raise RuntimeError(f"fish completion failed: {result.stderr}")
    for case, block in zip(cases, result.stdout[:-1].split("\x1e"), strict=True):
        head = case.left.rsplit(" ", 1)[-1]
        wanted = [head + x + ("/" if case.directory else "") for x in case.matches]
        found = sorted(row.partition("\t")[0] for row in block.splitlines())
        if found != wanted:
            raise AssertionError(f"fish candidates {case}\nexpected {wanted}\ngot {found}")
    print(f"PASS fish: {len(cases)} complete -C candidate sets")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cli", type=Path)
    args = parser.parse_args()
    bash = shutil.which("bash")
    if not bash:
        raise RuntimeError("Bash is required")
    with tempfile.TemporaryDirectory(prefix="paseo-shell-") as tmp:
        home = Path(tmp).resolve()
        cwd = home / "fixtures"
        (cwd / "work area" / "inner dir").mkdir(parents=True)
        (cwd / "work area" / "data file").touch()
        (cwd / "work archive").touch()
        (cwd / "--work-decoy").touch()
        env = dict(HOME=str(home), PATH=str(home / "empty"), LC_ALL="C.UTF-8", TERM="xterm",
                   PROBES=str(HERE), COMPLETIONS=str(HERE.parent / "completions"),
                   HISTFILE="/dev/null", INPUTRC="/dev/null")
        tree = discover(args.cli.resolve(strict=True), home, env)
        cases = list(contexts(tree, cwd))
        print(f"PASS CLI: {len(tree)} help pages, {sum(bool(p.children) for p in tree.values())} command groups")
        check_editor("bash", bash, cwd, env, cases)
        for shell in ("zsh", "fish"):
            exe = shutil.which(shell)
            if not exe:
                print(f"SKIP {shell}: not found on PATH (未测)")
            elif shell == "fish":
                check_fish(exe, cwd, env, cases)
            else:
                check_editor(shell, exe, cwd, env, cases)


if __name__ == "__main__":
    main()
