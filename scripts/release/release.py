#!/usr/bin/env python3
"""Private main-branch release worker. Build execution is delegated to an isolated unit."""
from __future__ import annotations

import argparse
import fcntl
import hashlib
import json
import logging
import os
import pwd
import re
import shlex
import shutil
import stat
import subprocess
import tarfile
import time
from pathlib import Path
from typing import Any

LOG = logging.getLogger("rust-paseo-release")
EXPECTED_ASSETS = {"rust-paseo-linux-aarch64.tar.gz", "rust-paseo-linux-x86_64.tar.gz", "SHA256SUMS"}
MAX_ATTEMPTS = 1 + 4  # First attempt plus four automatic retries.
PUBLISH_AS = ["/usr/bin/setpriv", "--reuid=ubuntu", "--regid=ubuntu", "--clear-groups", "--"]
RETRY_SECONDS = 300


class ReleaseError(RuntimeError):
    pass


def run(args: list[str], *, env: dict[str, str] | None = None, check: bool = True,
        capture: bool = True) -> subprocess.CompletedProcess:
    p = subprocess.run(args, env=env, check=False, text=True, capture_output=capture,
                       timeout=300 if capture else None)
    if check and p.returncode:
        # Do not log authentication errors containing signed URLs or raw API responses.
        raise ReleaseError(f"command failed ({p.returncode}): {' '.join(args[:3])}")
    return p


def digest(path: Path) -> str:
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


def validate_assets(output: Path) -> list[Path]:
    paths = [output / name for name in sorted(EXPECTED_ASSETS)]
    for path in paths:
        meta = path.lstat()
        if not stat.S_ISREG(meta.st_mode) or meta.st_nlink != 1 or not 0 < meta.st_size < 2**31:
            raise ReleaseError(f"invalid artifact {path.name}")
    manifest = output / 'SHA256SUMS'
    if manifest.stat().st_size > 1024:
        raise ReleaseError('oversized SHA256SUMS')
    expected = sorted(f'{digest(p)}  {p.name}' for p in paths if p != manifest)
    if sorted(manifest.read_text(encoding='ascii').splitlines()) != expected:
        raise ReleaseError('invalid SHA256SUMS or artifact digest')
    return paths


class GitStore:
    def __init__(self, config: dict[str, Any]):
        self.repo = Path(config["mirror"])
        self.remote = config["remote"]
        ssh = [*PUBLISH_AS, '/usr/bin/ssh', '-o', 'BatchMode=yes', '-o', 'StrictHostKeyChecking=yes']
        self.git_env = {"PATH": "/usr/bin:/bin", "HOME": config["git_home"], "GIT_TERMINAL_PROMPT": "0",
                        "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_SSH_VARIANT": "ssh",
                        "GIT_SSH_COMMAND": shlex.join(ssh)}

    def git(self, *args: str, check: bool = True) -> str:
        p = run(["git", "-C", str(self.repo), *args], env=self.git_env, check=check)
        return (p.stdout or "").strip()

    def fetch(self) -> str:
        if self.git('remote', 'get-url', 'origin') != self.remote:
            raise ReleaseError('unexpected mirror origin')
        self.git("fetch", "--no-tags", "origin", "+refs/heads/main:refs/remotes/origin/main")
        return self.git("rev-parse", "refs/remotes/origin/main")

    def is_commit(self, sha: str) -> bool:
        p = run(["git", "-C", str(self.repo), "cat-file", "-e", f"{sha}^{{commit}}"], env=self.git_env, check=False)
        return p.returncode == 0

    def first_parent_contains(self, ancestor: str, descendant: str) -> bool:
        return ancestor in self.git("rev-list", "--first-parent", descendant).splitlines()

    def first_parent(self, start: str, end: str) -> list[str]:
        out = self.git("rev-list", "--first-parent", "--reverse", f"{start}..{end}")
        return out.splitlines() if out else []

    def archive(self, sha: str, destination: Path) -> None:
        destination.mkdir(parents=True, exist_ok=True)
        # Older retries and skewed commit clocks must invalidate Cargo's mtime checks.
        args = ['git', '-C', str(self.repo), 'archive', '--format=tar', '--mtime=now', sha]
        with subprocess.Popen(args, env=self.git_env, stdout=subprocess.PIPE) as proc:
            with tarfile.open(fileobj=proc.stdout, mode='r|') as archive:
                archive.extractall(destination, filter='data')
        if proc.returncode:
            raise ReleaseError(f"could not archive source commit {sha}")

    def tag_commit(self, tag: str) -> str | None:
        p = run(["git", "ls-remote", self.remote, f"refs/tags/{tag}", f"refs/tags/{tag}^{{}}"],
                env=self.git_env)
        values = {line.split()[1]: line.split()[0] for line in (p.stdout or "").splitlines() if len(line.split()) == 2}
        return values.get(f"refs/tags/{tag}^{{}}", values.get(f"refs/tags/{tag}"))


class GitHub:
    def __init__(self, config: dict[str, Any]):
        self.repo = config["github_repo"]
        self.env = {"PATH": "/usr/bin:/bin", "HOME": config["git_home"], "GH_CONFIG_DIR": config["gh_config_dir"],
                    "GH_PROMPT_DISABLED": "1", "GH_NO_UPDATE_NOTIFIER": "1", "GIT_TERMINAL_PROMPT": "0"}
        self.exe = config["gh"]

    def call(self, *args: str, check: bool = True) -> subprocess.CompletedProcess:
        p = run([*PUBLISH_AS, self.exe, *args], env=self.env, check=False)
        if check and p.returncode:
            raise ReleaseError(f"gh {' '.join(args[:2])} failed ({p.returncode})")
        return p

    def require_private(self) -> None:
        p = self.call('repo', 'view', self.repo, '--json', 'visibility,nameWithOwner,isArchived')
        repo = json.loads(p.stdout)
        if repo.get('nameWithOwner') != self.repo or repo.get('visibility') != 'PRIVATE' or repo['isArchived']:
            raise ReleaseError('expected an active private repository with the configured owner and name')

    def info(self, tag: str) -> dict[str, Any] | None:
        p = self.call("release", "view", tag, "-R", self.repo,
                      "--json", "tagName,targetCommitish,isDraft,isPrerelease,url,assets", check=False)
        if p.returncode and p.stderr.strip() == 'release not found':
            return None
        if p.returncode:
            raise ReleaseError(f'failed to look up release {tag}')
        try:
            return json.loads(p.stdout)
        except (TypeError, json.JSONDecodeError) as e:
            raise ReleaseError(f"invalid GitHub release metadata for {tag}") from e

    def create_draft(self, tag: str, sha: str) -> None:
        notes = (f"Built from main commit `{sha}`.\n\n"
                 "Linux ARM64 and AMD64 packages. Verify downloads with `sha256sum -c SHA256SUMS`.\n")
        self.call("release", "create", tag, "-R", self.repo, "--target", sha,
                  "--title", f"rust-paseo main {sha[:12]}", "--notes", notes,
                  "--draft", "--latest=false")

    def upload(self, tag: str, paths: list[Path]) -> None:
        self.call("release", "upload", tag, *(str(p) for p in paths), "-R", self.repo, "--clobber")

    def publish(self, tag: str, latest: bool) -> None:
        self.call('release', 'edit', tag, '-R', self.repo, '--draft=false', '--target', tag.removeprefix('main-'),
                  '--latest=true' if latest else '--latest=false')


class SystemdBuilder:
    def __init__(self, config: dict[str, Any], git: GitStore):
        self.config, self.git = config, git

    def build(self, sha: str, job: Path) -> list[Path]:
        source, output = job / "source", job / "out"
        source.mkdir()
        output.mkdir()
        self.git.archive(sha, source)
        os.chmod(source, 0o755)
        build_uid = self.config['build_user']
        account = pwd.getpwnam(build_uid)
        if account.pw_uid == 0:
            raise ReleaseError('refusing privileged build account')
        os.chown(output, account.pw_uid, account.pw_gid)
        unit = f"rust-paseo-main-build-{sha[:20]}.service"
        target = self.config["target_dir"]
        toolchain = self.config["toolchain_dir"]
        props = [
            f"--unit={unit}", "--wait", "--pipe", "--collect", "--quiet", "--expand-environment=no",
            f"--property=User={build_uid}", "--property=Type=exec", "--property=ProtectSystem=strict",
            "--property=ProtectHome=tmpfs", "--property=PrivateTmp=yes", "--property=PrivateNetwork=yes",
            "--property=NoNewPrivileges=yes", "--property=ProtectKernelTunables=yes",
            "--property=ProtectKernelModules=yes", "--property=ProtectControlGroups=yes",
            "--property=LockPersonality=yes", "--property=RestrictSUIDSGID=yes",
            "--property=RestrictAddressFamilies=AF_UNIX", "--property=MemoryMax=8G",
            "--property=CPUQuota=200%", "--property=TasksMax=256", "--property=Nice=12",
            "--property=UMask=0022", "--property=WorkingDirectory=/workspace/source",
            "--property=TemporaryFileSystem=/workspace", "--property=PrivateDevices=yes",
            "--property=ProtectProc=invisible", "--property=RuntimeMaxSec=90min", "--property=LimitCORE=0",
            "--property=InaccessiblePaths=-/run/user -/run/systemd/private -/run/dbus -/dev/shm",
            f"--property=BindPaths={target}",
            f"--property=BindReadOnlyPaths={source}:/workspace/source",
            f"--property=BindPaths={output}:/workspace/out",
            f"--property=BindReadOnlyPaths={toolchain}:/opt/rust-paseo-rust",
            f"--property=ReadWritePaths={target} /workspace/out",
            f"--property=Environment=CARGO_TARGET_DIR={target}",
            f"--property=Environment=CARGO_HOME={target}/cargo",
            "--property=Environment=CARGO_INCREMENTAL=0", "--property=Environment=CARGO_BUILD_JOBS=2",
            "--property=Environment=CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER=x86_64-linux-gnu-gcc",
            "--property=Environment=CC_x86_64_unknown_linux_gnu=x86_64-linux-gnu-gcc",
            "--property=Environment=AR_x86_64_unknown_linux_gnu=x86_64-linux-gnu-ar",
            "--property=Environment=PATH=/opt/rust-paseo-rust/bin:/usr/bin:/bin",
            "--property=Environment=HOME=/tmp", "--property=Environment=PASEO_HOME=/tmp/paseo-home",
            "--property=Environment=TMPDIR=/tmp",
        ]
        command = ["systemd-run", *props, "/usr/local/libexec/rust-paseo-release/build.sh", sha]
        LOG.info("building %s (ARM64 and AMD64) in %s", sha, unit)
        run(command, capture=False)
        return validate_assets(output)


class ReleaseManager:
    def __init__(self, config_path: Path):
        self.config_path = config_path
        self.config = json.loads(config_path.read_text())
        self.state_path = Path(self.config["state"])
        self.lock_path = Path(self.config["lock"])
        self.git = GitStore(self.config)
        self.github = GitHub(self.config)
        self.builder = SystemdBuilder(self.config, self.git)

    def _locked(self):
        self.lock_path.parent.mkdir(parents=True, exist_ok=True)
        f = self.lock_path.open("a")
        try:
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as e:
            f.close()
            raise ReleaseError("another release poll is already running") from e
        return f

    def _load(self) -> dict[str, Any]:
        if not self.state_path.exists():
            raise ReleaseError("not initialized; run install/init first")
        return json.loads(self.state_path.read_text())

    def _save(self, state: dict[str, Any]) -> None:
        state["updated_at"] = int(time.time())
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.state_path.with_suffix(".tmp")
        tmp.write_text(json.dumps(state, indent=2, sort_keys=True) + "\n")
        os.chmod(tmp, 0o640)
        os.replace(tmp, self.state_path)

    def initialize(self, baseline: str | None = None) -> None:
        lock = self._locked()
        try:
            if self.state_path.exists():
                raise ReleaseError("already initialized; state will not be reset")
            self.github.require_private()
            head = self.git.fetch()
            baseline = baseline or head
            if not re.fullmatch(r"[0-9a-f]{40}", baseline or "") or not self.git.is_commit(baseline) or not self.git.first_parent_contains(baseline, head):
                raise ReleaseError("baseline must be a full SHA on the current remote main first-parent chain")
            self._save({"schema": 1, "baseline": baseline, "cursor": baseline,
                        "released": {}, "failures": {}, "paused": False, "last_checked": None})
            LOG.info("release baseline initialized at %s; older commits will not be published", baseline)
        finally:
            lock.close()

    def _verify(self, sha: str, info: dict[str, Any] | None, *, draft: bool,
                paths: list[Path] | None = None) -> None:
        tag = f'main-{sha}'
        if (not info or info.get('tagName') != tag or info.get('targetCommitish') != sha
                or info.get('isDraft') is not draft or info.get('isPrerelease') is not False):
            raise ReleaseError(f'unexpected release metadata for {tag}')
        # A GitHub draft can have a pending tag which only exists after publication.
        target = self.git.tag_commit(tag)
        if target != sha and not (draft and target is None):
            raise ReleaseError(f'tag {tag} points to {target}, expected {sha}')
        assets = info.get('assets', [])
        names = {a['name'] for a in assets}
        if not names <= EXPECTED_ASSETS or len(names) != len(assets):
            raise ReleaseError(f'unexpected assets for {tag}')
        if draft and paths is None:
            return  # Interrupted uploads may be incomplete.
        if names != EXPECTED_ASSETS:
            raise ReleaseError(f'missing assets for {tag}')
        for asset in assets:
            if (asset.get('state') != 'uploaded' or asset.get('size', 0) <= 0
                    or not re.fullmatch(r'sha256:[0-9a-f]{64}', asset.get('digest') or '')):
                raise ReleaseError(f'incomplete asset for {tag}')
        if paths:
            local = {p.name: (p.stat().st_size, 'sha256:' + digest(p)) for p in paths}
            remote = {a['name']: (a['size'], a['digest']) for a in assets}
            if local != remote:
                raise ReleaseError(f'asset size or checksum mismatch for {tag}')

    def _publish_commit(self, sha: str, latest: bool) -> dict[str, Any]:
        tag = f'main-{sha}'
        info = self.github.info(tag)
        if info and not info.get('isDraft'):
            self._verify(sha, info, draft=False)
            LOG.info('release already complete: %s', tag)
            return info
        job = Path(self.config['jobs_dir']) / sha
        if job.exists():
            shutil.rmtree(job)
        job.mkdir(mode=0o710, parents=True)
        try:
            assets = self.builder.build(sha, job)
            for p in assets:
                os.chmod(p, 0o644)
            os.chmod(job / 'out', 0o755)
            self.github.require_private()
            if info is None:
                self.github.create_draft(tag, sha)
            self._verify(sha, self.github.info(tag), draft=True)
            self.github.upload(tag, assets)
            self._verify(sha, self.github.info(tag), draft=True, paths=assets)
            if not self.git.first_parent_contains(sha, self.git.fetch()):
                raise ReleaseError('remote main changed during build, refusing to publish')
            self.github.require_private()
            self.github.publish(tag, latest)
            final = self.github.info(tag)
            self._verify(sha, final, draft=False, paths=assets)
            LOG.info('published %s (latest=%s)', tag, latest)
            return final
        finally:
            shutil.rmtree(job)

    def _attempt(self, state: dict[str, Any], sha: str, *, latest: bool = True) -> bool:
        try:
            info = self._publish_commit(sha, latest)
            state["released"][sha] = {"tag": f"main-{sha}", "url": info.get("url"), "released_at": int(time.time())}
            state["failures"].pop(sha, None)
            return True
        except Exception as e:
            previous = state["failures"].get(sha, {})
            attempts = previous.get("attempts", 0) + 1
            abandoned = attempts >= MAX_ATTEMPTS
            state["failures"][sha] = {"attempts": attempts, "last_error": str(e)[-2000:],
                                      "retry_after": int(time.time()) + RETRY_SECONDS,
                                      "quarantined": abandoned, "updated_at": int(time.time())}
            LOG.error("release failed for %s (attempt %d/%d) %s%s", sha, attempts, MAX_ATTEMPTS,
                      e, ", quarantining so later commits can proceed" if abandoned else "")
            return False

    def poll(self) -> None:
        lock = self._locked()
        try:
            state = self._load()
            if state.get("paused"):
                LOG.info("release polling paused")
                return
            self.github.require_private()
            head = self.git.fetch()
            cursor = state['cursor']
            for previous in {cursor, state.get('last_seen', cursor)}:
                if not self.git.first_parent_contains(previous, head):
                    raise ReleaseError(f'remote main lost {previous} on its first-parent chain, manual review required')
            state['last_checked'] = int(time.time())
            state['last_seen'] = head
            self._save(state)
            commits = self.git.first_parent(cursor, head)
            LOG.info("remote main=%s; %d first-parent commit(s) queued", head, len(commits))
            for sha in commits:
                if sha in state["released"]:
                    state["cursor"] = sha
                    continue
                failure = state["failures"].get(sha, {})
                if failure.get("quarantined"):
                    state["cursor"] = sha
                    continue
                if failure and failure.get("retry_after", 0) > time.time():
                    LOG.warning("waiting to retry %s; later main commits remain queued", sha)
                    break
                if not self._attempt(state, sha):
                    failure = state["failures"][sha]
                    if failure["quarantined"]:
                        state["cursor"] = sha
                        self._save(state)
                        continue
                    self._save(state)
                    break
                state["cursor"] = sha
                self._save(state)
            # Retry a quarantined commit only when explicitly requested, not on every poll.
            self._save(state)
        finally:
            lock.close()

    def retry(self, sha: str) -> None:
        lock = self._locked()
        try:
            state = self._load()
            if not re.fullmatch(r"[0-9a-f]{40}", sha) or not self.git.is_commit(sha):
                raise ReleaseError(f"unknown full commit SHA {sha}")
            if sha in state["released"]:
                LOG.info("%s already released", sha)
                return
            if sha not in state['failures']:
                raise ReleaseError('retry requires a previously failed main commit')
            self.github.require_private()
            head = self.git.fetch()
            for previous in {sha, state['cursor'], state.get('last_seen', state['cursor'])}:
                if not self.git.first_parent_contains(previous, head):
                    raise ReleaseError('retry cannot proceed after a main history rewrite')
            newer = set(self.git.first_parent(sha, head)) & state['released'].keys()
            quarantined = state['failures'][sha]['quarantined']
            if not self._attempt(state, sha, latest=not newer):
                state['failures'][sha]['quarantined'] |= quarantined
                self._save(state)
                raise ReleaseError(f"retry failed; see failure details in {self.state_path}")
            self._save(state)
            LOG.info("retry published %s", sha)
        finally:
            lock.close()

    def set_paused(self, paused: bool) -> None:
        lock = self._locked()
        try:
            state = self._load()
            state["paused"] = paused
            self._save(state)
            LOG.info("release polling %s", "paused" if paused else "resumed")
        finally:
            lock.close()

    def status(self) -> None:
        s = self._load()
        print(json.dumps({k: s.get(k) for k in ("baseline", "cursor", "last_checked", "paused", "released", "failures")}, indent=2, sort_keys=True))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default="/etc/rust-paseo-release/config.json")
    parser.add_argument("action", choices=("init", "poll", "status", "pause", "resume", "retry"))
    parser.add_argument("value", nargs="?")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    manager = ReleaseManager(Path(args.config))
    try:
        if args.action == "init":
            manager.initialize(args.value)
        elif args.action == "poll":
            manager.poll()
        elif args.action == "status":
            manager.status()
        elif args.action == "pause":
            manager.set_paused(True)
        elif args.action == "resume":
            manager.set_paused(False)
        elif args.action == "retry":
            if not args.value:
                raise ReleaseError("retry requires a full commit SHA")
            manager.retry(args.value)
    except (ReleaseError, OSError, ValueError, KeyError, subprocess.TimeoutExpired) as e:
        LOG.error("%s", e)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
