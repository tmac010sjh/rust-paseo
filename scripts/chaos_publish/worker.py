"""Child-only probes around the real chaos_resume CLI. No simulated round or export."""
from __future__ import annotations

import os
from pathlib import Path
import select
import sys
import tempfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from chaos_resume import run


class OwnedScratch(tempfile.TemporaryDirectory):
    """Keep even the killed writer's rp6r- binary copy under the supervisor's lease."""

    def __init__(self, *args, **kwargs):
        if kwargs.get("dir") == "/tmp":
            kwargs["dir"] = Path.cwd()
        super().__init__(*args, **kwargs)


class OneBadRequest(run.OfflineRound):
    # Only the burst uses index 1. A new OfflineRound is created for each round.
    rejected = False

    def command(self, home, args, timeout=30):
        if args[:2] == ["run", "bench-stream:1"] and not OneBadRequest.rejected:
            try:
                return super().command(home, [*args, "--rp7f-invalid-option"], timeout)
            except run.harness.ChaosError as exc:
                OneBadRequest.rejected = str(exc) == "isolated CLI command failed (2): run"
                raise  # the harness itself must count and commit the failed creation
        return super().command(home, args, timeout)


def main():
    stage, directory = sys.argv[1], Path(sys.argv[2])
    sys.argv[1:3] = ["--checkpoint", str(directory)]
    first = stage == "after_commit"
    if not first:
        sys.argv.append("--resume")
    elif directory.name == "failed":
        run.OfflineRound = OneBadRequest
    tempfile.TemporaryDirectory = OwnedScratch

    launches = []

    def watch(event, args):
        if event == "subprocess.Popen":
            argv = args[1]
            launches.append(argv[3:5] == ["daemon", "start"])
            if not first or argv[1] != "--home" or not Path(argv[2]).is_relative_to(Path.cwd()):
                raise RuntimeError("unexpected_cli_start")

    sys.addaudithook(watch)

    def counts():
        return dict(cli=len(launches), daemon_starts=sum(launches), rejected=OneBadRequest.rejected)

    def pause(inode=None):
        run.emit("barrier", stage=stage, inode=inode, **counts())
        # The supervisor owns the pipe. Neither timeout nor EOF may continue publication.
        select.select([sys.stdin], [], [], 30)
        raise SystemExit(3)

    if first:
        emit = run.emit

        def committed(event, **data):
            emit(event, **data)
            if event == "committed" and data["number"] == 2:
                pause()

        run.emit = committed
    elif stage in ("before_replace", "after_replace"):
        replace, fsync = Path.replace, os.fsync
        synced = None

        def sync(fd):
            nonlocal synced
            fsync(fd)
            synced = os.fstat(fd)

        def publish(source, target):
            if target != directory / "report.json" or source.parent != directory:
                return replace(source, target)
            info = source.stat()
            if (synced is None or not os.path.samestat(synced, info)
                    or synced.st_size != info.st_size or synced.st_mtime_ns != info.st_mtime_ns):
                raise RuntimeError("unsynced_report")
            if stage == "before_replace":
                pause(info.st_ino)
            result = replace(source, target)
            if stage == "after_replace":
                pause(info.st_ino)
            return result

        os.fsync = sync
        Path.replace = publish

    status = run.main()
    run.emit("observed", **counts())
    return status


if __name__ == "__main__":
    raise SystemExit(main())
