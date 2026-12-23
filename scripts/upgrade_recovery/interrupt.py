"""Stop an isolated Deployment at real filesystem boundaries (Linux, single-threaded)."""

import fcntl
import json
import multiprocessing
import os
from pathlib import Path
import signal

from release import deploy


def _observe(d, point, pipe):
    # Only installed in the forked worker. Never replace Deployment logic or
    # fake a syscall result. The parent does not acknowledge a hit: it kills us.
    def hit(name):
        if name == point:
            pipe.send(name)
            pipe.recv()
            raise RuntimeError("unexpected resume")

    rename, replace, fsync = os.rename, os.replace, os.fsync
    link, unlink, rmdir = os.link, os.unlink, os.rmdir

    def pin(src, dst, **kwargs):
        result = link(src, dst, **kwargs)
        for name, path in d.pins.items():
            if Path(dst) == path:
                hit(f"pin.{name}")
        return result

    def publish(src, dst, **kwargs):
        version = Path(dst).parent == d.versions
        if version:
            hit("stage.ready")
        if Path(dst) == d.trash:
            hit("prune.before-rename")
        result = rename(src, dst, **kwargs)
        if Path(dst) == d.trash:
            hit("prune.isolated")
        if version:
            hit("stage.published")
        return result

    def swap(src, dst, **kwargs):
        path = Path(dst)
        name = {d.current: "current", d.previous: "previous",
                d.entry / deploy.BINARY: "entry"}.get(path)
        if name:
            hit(name + ".linked")  # temporary link exists, rename not yet issued
        result = replace(src, dst, **kwargs)
        if path == d.journal and json.loads(path.read_bytes()).get("phase") in ("install", "rollback"):
            hit("switch.intent")
        if name:
            hit(name + ".replaced")  # prior to sync_dir and any subsequent audit
        return result

    def synced(fd):
        result = fsync(fd)
        if point == "stage.binary-synced":
            for path in d.root.glob(".stage-*/" + deploy.BINARY):
                if os.path.samestat(os.fstat(fd), path.stat()):
                    hit(point)
        log = d.root / "deploy.jsonl"
        if point.startswith("audit.") and os.path.samestat(os.fstat(fd), log.stat()):
            hit("audit." + json.loads(log.read_text().splitlines()[-1])["action"])
        return result

    def removed_file(path, **kwargs):
        if Path(path).parent == d.trash:
            hit("prune.before-unlink")
        result = unlink(path, **kwargs)
        if Path(path) == d.trash / deploy.BINARY:
            hit("prune.binary-unlinked")
        if Path(path) == d.pins["target"]:
            hit("pin.target-removed")
        return result

    def removed_dir(path, **kwargs):
        result = rmdir(path, **kwargs)
        if Path(path) == d.trash:
            hit("prune.version-removed")
        return result

    os.rename, os.replace, os.fsync = publish, swap, synced
    os.link, os.unlink, os.rmdir = pin, removed_file, removed_dir


def _check_lock(d, held):
    with (d.root / ".deploy.lock").open("r") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            if not held:
                raise AssertionError("deployment lock not released after SIGKILL")
        else:
            if held:
                raise AssertionError("checkpoint outside deployment lock")


def interrupt(d, point, action):
    """Run action under the real deployment lock; return only after a confirmed SIGKILL."""
    ctx = multiprocessing.get_context("fork")
    parent, worker = ctx.Pipe()

    def run():
        parent.close()
        _observe(d, point, worker)
        action()
        raise AssertionError(f"operation completed without hitting {point}")

    with parent, worker:
        child = ctx.Process(target=run)
        child.start()
        worker.close()
        try:
            if not parent.poll(30):
                raise TimeoutError(f"no notification for {point}")
            if parent.recv() != point:
                raise AssertionError(f"wrong notification for {point}")
            _check_lock(d, held=True)
        except EOFError as error:
            raise AssertionError(f"worker exited before {point}") from error
        finally:
            child.kill()
            child.join(10)
        if child.exitcode != -signal.SIGKILL:
            raise AssertionError(f"{point}: expected SIGKILL, got {child.exitcode}")
        child.close()
        _check_lock(d, held=False)
