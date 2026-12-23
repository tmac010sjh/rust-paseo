#!/usr/bin/env python3
"""Validated local deployments. Does not download releases or select a production root.

current -> entry/ is permanent after adoption. Only entry/rust-paseo is replaced;
atomic version-directory symlinks alone are NOT safe against concurrent pruning:
a path lookup may still be following the old symlink when its target is removed.
"""
from __future__ import annotations

import argparse
from contextlib import contextmanager
import fcntl
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import shutil
import stat
import struct
import subprocess
import tarfile
import tempfile
import time
import uuid

BINARY = "rust-paseo"
NEXT_LINK = ".deploy-next"
MAX_BINARY_SIZE = 512 * 1024 * 1024
MAX_BUILD_SIZE = 4 * 1024
MAX_OPTIONAL_SIZE = 1024 * 1024
VERSION_NAME = re.compile(r"[a-f0-9]{40}-[a-f0-9]{64}")
REQUIRED = {BINARY, "BUILD.txt"}
LIMITS = {BINARY: MAX_BINARY_SIZE, "BUILD.txt": MAX_BUILD_SIZE,
          "LICENSE": MAX_OPTIONAL_SIZE, "NOTICE": MAX_OPTIONAL_SIZE}
TARGETS = {"aarch64": (183, "aarch64-unknown-linux-gnu"),
           "x86_64": (62, "x86_64-unknown-linux-gnu")}


class DeployError(RuntimeError):
    pass


def digest(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def check_build(path: Path, commit: str) -> None:
    expected = [f"Source commit: {commit}", f"Target: {TARGETS[platform.machine()][1]}"]
    lines = path.read_text().splitlines()
    if lines[:2] != expected or len(lines) not in (2, 3) or (
            len(lines) == 3 and (not lines[2].startswith("Ref: ") or not lines[2][5:])):
        raise DeployError("package BUILD.txt does not match requested commit and host")


def file_state(path: Path) -> dict:
    result = {"path": str(path)}
    try:
        result.update(resolved=str(path.resolve()),
                      symlink=os.readlink(path) if path.is_symlink() else None)
        meta = path.stat()
        result.update(size=meta.st_size, mode=oct(stat.S_IMODE(meta.st_mode)),
                      inode=meta.st_ino, device=meta.st_dev,
                      mtime_ns=meta.st_mtime_ns, ctime_ns=meta.st_ctime_ns,
                      executable=os.access(path, os.X_OK))
    except OSError as error:
        result.update(error=type(error).__name__, errno=error.errno)
    return result


def elf_info(path: Path) -> dict:
    """Read bounded ELF64 headers, including the interpreter responsible for ENOENT."""
    # The final component must itself be a file: hard-linking a relative
    # symlink into a different directory changes what it resolves to.
    meta = path.lstat()
    if not stat.S_ISREG(meta.st_mode) or not os.access(path, os.X_OK):
        raise DeployError("binary must be an executable regular file")
    with path.open("rb") as stream:
        header = stream.read(64)
        if len(header) != 64 or header[:7] != b"\x7fELF\x02\x01\x01":
            raise DeployError("expected little-endian ELF64 executable")
        kind, machine = struct.unpack_from("<HH", header, 16)
        offset = struct.unpack_from("<Q", header, 32)[0]
        size, count = struct.unpack_from("<HH", header, 54)
        if (kind not in (2, 3) or size != 56 or not 0 < count <= 1024
                or offset + size * count > meta.st_size):
            raise DeployError("invalid ELF program headers")
        interpreter = None
        for index in range(count):
            stream.seek(offset + index * size)
            ph = stream.read(size)
            if struct.unpack_from("<I", ph)[0] != 3:
                continue
            start = struct.unpack_from("<Q", ph, 8)[0]
            length = struct.unpack_from("<Q", ph, 32)[0]
            if interpreter is not None or not 2 <= length <= 4096 or start + length > meta.st_size:
                raise DeployError("invalid ELF interpreter header")
            stream.seek(start)
            raw = stream.read(length)
            if raw[-1:] != b"\0" or b"\0" in raw[:-1]:
                raise DeployError("invalid ELF interpreter path")
            interpreter = os.fsdecode(raw[:-1])
            if not interpreter.startswith("/"):
                raise DeployError("ELF interpreter must be absolute")
    return {"machine": machine, "interpreter": interpreter,
            "interpreter_state": file_state(Path(interpreter)) if interpreter else None,
            "interpreter_executable": interpreter is None or (
                Path(interpreter).is_file() and os.access(interpreter, os.X_OK))}


def verify_binary(path: Path) -> dict:
    info = elf_info(path)
    native = TARGETS.get(platform.machine())
    if native is None or info["machine"] != native[0]:
        raise DeployError("ELF architecture does not match this host")
    if not info["interpreter_executable"]:
        raise DeployError("ELF interpreter is missing or not executable")
    # Never inherit a real provider home, API credentials or a production daemon.
    with tempfile.TemporaryDirectory(prefix="paseo-deploy-check-") as scratch:
        env = {"HOME": scratch, "PASEO_HOME": scratch, "PATH": "/usr/bin:/bin", "PI_OFFLINE": "1"}
        for flag, marker in [("--version", "rust-paseo "), ("--help", "Usage:")]:
            try:
                result = subprocess.run([str(path), flag], env=env, cwd=scratch,
                                        capture_output=True, text=True, timeout=15, check=False)
            except (OSError, subprocess.TimeoutExpired) as error:
                raise DeployError(f"binary {flag} could not start") from error
            if result.returncode or marker not in result.stdout:
                raise DeployError(f"binary {flag} validation failed")
    return info


def snapshot(path: Path) -> dict:
    result = file_state(path)
    try:
        result.update(elf_info(path))
    except (OSError, DeployError) as error:
        result["error"] = type(error).__name__
    return result


def sync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def file_id(path: Path, *, directory: bool = False) -> str | None:
    """Identify the directory entry itself, never the target of a symlink."""
    try:
        meta = path.lstat()
    except FileNotFoundError:
        return None
    if not (stat.S_ISDIR if directory else stat.S_ISREG)(meta.st_mode):
        kind = "directory" if directory else "regular file"
        raise DeployError(f"expected a real {kind}: {path.name}")
    return f"{meta.st_dev}:{meta.st_ino}"


def valid_id(value) -> bool:
    return isinstance(value, str) and bool(re.fullmatch(r"[0-9]+:[0-9]+", value))


def read_record(path: Path) -> dict | None:
    if file_id(path) is None:
        return None
    if path.stat().st_size > 4096:
        raise DeployError(f"oversized deployment record: {path.name}")
    try:
        record = json.loads(path.read_bytes())
    except ValueError as error:
        raise DeployError(f"invalid deployment record: {path.name}") from error
    if not isinstance(record, dict):
        raise DeployError(f"invalid deployment record: {path.name}")
    return record


def write_record(path: Path, record: dict | None) -> None:
    if record is None:
        path.unlink(missing_ok=True)
    else:
        with tempfile.NamedTemporaryFile(dir=path.parent, prefix=".record-", delete=False) as stream:
            tmp = Path(stream.name)
            try:
                stream.write(json.dumps(record, sort_keys=True).encode())
                stream.flush()
                os.fsync(stream.fileno())
                os.replace(tmp, path)
            finally:
                tmp.unlink(missing_ok=True)
    sync_dir(path.parent)


def valid_request(value) -> bool:
    return value is None or (isinstance(value, str) and bool(re.fullmatch(r"[a-zA-Z0-9_.:-]{1,128}", value)))


def atomic_link(source: Path, destination: Path) -> None:
    # Sources live in the locked root or a private import directory. Use a
    # known staging name so a killed rename cannot leak an entire executable.
    tmp = source.parent / NEXT_LINK
    os.link(source, tmp, follow_symlinks=False)  # never unlink a pre-existing object
    try:
        os.replace(tmp, destination)
        sync_dir(destination.parent)
    finally:
        tmp.unlink(missing_ok=True)


class Service:
    def __init__(self, name: str, home: Path, *, user: bool = False):
        if not re.fullmatch(r"[A-Za-z0-9_.@-]+\.service", name):
            raise DeployError("expected an explicit systemd service name")
        self.name, self.home = name, home.resolve()
        self.systemctl = ["systemctl", *(["--user"] if user else [])]

    def restart(self, binary: Path) -> None:
        verify_binary(binary)
        # A failed update or a previous exec failure can exhaust StartLimitBurst.
        # Clear it only for the explicitly selected service, after validation.
        for args in (["reset-failed", self.name], ["restart", self.name],
                     ["is-active", "--quiet", self.name]):
            result = subprocess.run([*self.systemctl, *args], capture_output=True, timeout=60, check=False)
            if result.returncode:
                raise DeployError(f"systemd {args[0]} failed (exit {result.returncode})")
        self.wait_healthy(binary)

    def wait_healthy(self, binary: Path) -> None:
        deadline = time.monotonic() + 15
        env = {"HOME": str(self.home), "PASEO_HOME": str(self.home), "PATH": "/usr/bin:/bin"}
        while True:
            result = subprocess.run([str(binary), "--home", str(self.home), "daemon", "status", "--json"],
                                    env=env, cwd=self.home, capture_output=True, text=True, timeout=10, check=False)
            try:
                status = json.loads(result.stdout)
            except ValueError:
                status = {}
            if (result.returncode == 0 and status.get("localDaemon") == "running"
                    and status.get("connectedDaemon") == "reachable"):
                return
            if time.monotonic() >= deadline:
                raise DeployError("daemon did not become healthy")
            time.sleep(0.05)


class Deployment:
    def __init__(self, root: Path):
        self.root = root.resolve()
        self.entry = self.root / "entry"
        self.current = self.root / "current"
        self.versions = self.root / "versions"
        self.previous = self.root / "previous"
        self.binary = self.current / BINARY
        self.journal = self.root / ".deploy-switch.json"
        self.prune_journal = self.root / ".deploy-prune.json"
        self.trash = self.root / ".deploy-trash"
        self.pins = {name: self.root / f".deploy-{name}" for name in ("old", "target", "prior")}

    @contextmanager
    def locked(self):
        self.root.mkdir(parents=True, exist_ok=True)
        with (self.root / ".deploy.lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            for directory in (self.entry, self.versions):
                directory.mkdir(exist_ok=True)
                if directory.is_symlink() or not directory.is_dir():
                    raise DeployError("managed directories must be real directories")
            # Recovery is serialized with *every* reader/writer, including inspect.
            receipt = self._recover_switch()
            self._recover_prune()
            yield receipt

    def audit(self, action: str, **details) -> dict:
        event = {"time_ns": time.time_ns(), "action": action,
                 "current": file_state(self.current),
                 "binary": snapshot(self.binary), **details}
        with (self.root / "deploy.jsonl").open("a") as log:
            log.write(json.dumps(event, sort_keys=True) + "\n")
            log.flush()
            os.fsync(log.fileno())
        return event

    def _stage(self, archive: Path, checksum: str, commit: str) -> Path:
        if not re.fullmatch(r"[a-f0-9]{64}", checksum) or not re.fullmatch(r"[a-f0-9]{40}", commit):
            raise DeployError("expected SHA256 and full source commit")
        # Copy first: validation and extraction must see the SAME bytes even if
        # the caller replaces the download concurrently.
        with tempfile.TemporaryDirectory(prefix=".stage-", dir=self.root) as tmp:
            stage = Path(tmp)
            package = stage / "package.tar.gz"
            shutil.copyfile(archive, package)
            if digest(package) != checksum:
                raise DeployError("archive SHA256 mismatch")
            with tarfile.open(package, "r:gz") as tar:
                names = set()
                for member in tar:
                    if (member.name not in LIMITS or member.name in names
                            or not member.isfile() or not 0 < member.size <= LIMITS[member.name]
                            or (member.name == BINARY and not member.mode & 0o111)):
                        raise DeployError("invalid package member or executable mode")
                    names.add(member.name)
                    with tar.extractfile(member) as source, (stage / member.name).open("wb") as target:
                        shutil.copyfileobj(source, target)
                        if member.name == BINARY:
                            os.fchmod(target.fileno(), 0o755)
                        target.flush()
                        os.fsync(target.fileno())
                if names not in (REQUIRED, LIMITS.keys()):
                    raise DeployError("package must contain binary and BUILD.txt, with optional LICENSE/NOTICE pair")
            check_build(stage / "BUILD.txt", commit)
            binary = stage / BINARY
            verify_binary(binary)
            # The content hash also covers a changed package for the same commit.
            version = self.versions / f"{commit}-{checksum}"
            package.unlink()
            if file_id(version, directory=True):
                # Older deployments pruned in place. Only repair missing files
                # from this exact, verified archive, never replace a survivor.
                present = {p.name for p in version.iterdir()}
                if not present <= names or any(
                        not file_id(version / name)
                        or (version / name).stat().st_size != (stage / name).stat().st_size
                        or digest(version / name) != digest(stage / name) for name in present):
                    raise DeployError("immutable version has been modified")
                for name in names - present:
                    os.link(stage / name, version / name)
                sync_dir(version)
            else:
                sync_dir(stage)
                os.rename(stage, version)
                sync_dir(self.versions)
            return version / BINARY

    def _adopt(self) -> None:
        if self.current.is_symlink() and os.readlink(self.current) == "entry":
            return
        if self.current.exists() and not self.current.is_symlink():
            raise DeployError("legacy current must be a symlink; refusing to remove a directory")
        if self.binary.exists():
            # Copy legacy content instead of sharing an inode with an unmanaged
            # installer that might overwrite its target in place later.
            verify_binary(self.binary)
            with tempfile.TemporaryDirectory(prefix=".import-", dir=self.root) as tmp:
                imported = Path(tmp) / BINARY
                shutil.copyfile(self.binary, imported)
                imported.chmod(0o755)
                with imported.open("rb") as stream:
                    os.fsync(stream.fileno())
                verify_binary(imported)
                atomic_link(imported, self.entry / BINARY)
        tmp = self.root / f".current-{uuid.uuid4().hex}"
        try:
            tmp.symlink_to("entry", target_is_directory=True)
            os.replace(tmp, self.current)
            sync_dir(self.root)
        finally:
            tmp.unlink(missing_ok=True)
        self.audit("adopted")

    def _cleanup_switch(self, tx: dict, *, acknowledged: bool = False) -> dict | None:
        # A cleanup record is durable both before the first pin and after
        # commit. Missing pins are expected if either operation was interrupted.
        for name, path in self.pins.items():
            if tx["pins"][name] is not None:
                path.unlink(missing_ok=True)
        sync_dir(self.root)
        # For an unkeyed rollback only this final write acknowledges success.
        # Death during pin cleanup is still a retry, not a new exchange.
        receipt = None if acknowledged else tx["receipt"]
        write_record(self.journal, {"receipt": receipt} if receipt else None)
        return receipt

    def _finish_switch(self, tx: dict, *, recovered: bool = False) -> dict | None:
        rollback = tx["phase"] == "rollback"
        if tx["phase"] != "restore":
            tx["receipt"] = None
            if rollback:
                tx["receipt"] = {"request_id": tx["request_id"], "current": file_id(self.binary),
                                 "previous": file_id(self.previous)}
        # Commit the result and its retry semantics together, before dropping pins.
        tx["phase"] = "cleanup"
        write_record(self.journal, tx)
        return self._cleanup_switch(tx, acknowledged=rollback and not recovered and tx["request_id"] is None)

    def _publish(self, tx: dict) -> None:
        pins = tx["pins"]
        if pins["old"] and file_id(self.previous) != pins["old"]:
            atomic_link(self.pins["old"], self.previous)
        if file_id(self.binary) != pins["target"]:
            atomic_link(self.pins["target"], self.entry / BINARY)

    def _restore(self, tx: dict) -> None:
        pins = tx["pins"]
        if pins["old"] and file_id(self.binary) != pins["old"]:
            atomic_link(self.pins["old"], self.entry / BINARY)
        if file_id(self.previous) != pins["prior"]:
            if pins["prior"]:
                atomic_link(self.pins["prior"], self.previous)
            else:
                self.previous.unlink()
                sync_dir(self.root)

    def _recover_switch(self) -> dict | None:
        tx = read_record(self.journal)
        actual = {name: file_id(path) for name, path in self.pins.items()}
        pending_link = file_id(self.root / NEXT_LINK)
        receipt = tx.get("receipt") if tx else None
        if receipt is not None and not (
                isinstance(receipt, dict) and set(receipt) == {"request_id", "current", "previous"}
                and valid_request(receipt["request_id"]) and valid_id(receipt["current"])
                and valid_id(receipt["previous"])):
            raise DeployError("invalid rollback receipt")
        if tx is None or (set(tx) == {"receipt"} and receipt):
            if pending_link or any(actual.values()):
                raise DeployError("unexpected deployment pin without a transaction")
            return receipt
        pins = tx.get("pins")
        phase = tx.get("phase")
        if not (set(tx) == {"phase", "pins", "request_id", "receipt"}
                and phase in ("install", "rollback", "restore", "cleanup")
                and valid_request(tx["request_id"]) and isinstance(pins, dict)
                and pins.keys() == self.pins.keys() and valid_id(pins["target"])
                and all(value is None or valid_id(value) for value in pins.values())
                and all(value == pins[name] or (phase == "cleanup" and value is None)
                        for name, value in actual.items())
                and (phase != "rollback" or pins["target"] == pins["prior"])
                and (pending_link is None or pending_link in pins.values())):
            raise DeployError("invalid deployment transaction or changed pins")
        if pending_link:
            (self.root / NEXT_LINK).unlink()
        if phase == "cleanup":
            return self._cleanup_switch(tx)
        if not self.current.is_symlink() or os.readlink(self.current) != "entry":
            raise DeployError("cannot recover an unmanaged entry")
        current, previous = file_id(self.binary), file_id(self.previous)
        if current not in (pins["old"], pins["target"]) or previous not in (pins["old"], pins["prior"]):
            raise DeployError("deployment changed outside transaction")
        # Rollbacks carry durable forward intent. For installs, the entry rename
        # is the decision point. An interrupted error handler always undoes.
        undo = phase == "restore" or (phase == "install" and current != pins["target"])
        if pins["old"]:
            verify_binary(self.pins["old"])
        if undo:
            tx["phase"] = "restore"
            self._restore(tx)
        else:
            verify_binary(self.pins["target"])
            self._publish(tx)
        sync_dir(self.entry)  # a previous process may have died just after rename
        self.audit("switch_recovered", operation=phase, restored=undo)
        return self._finish_switch(tx, recovered=True)

    def _activate(self, candidate: Path, service: Service | None, *, receipt: dict | None,
                  request_id: str | None = None) -> None:
        verify_binary(candidate)
        self._adopt()
        sources = {"old": self.binary, "target": candidate, "prior": self.previous}
        pins = {name: file_id(path) for name, path in sources.items()}
        if pins["old"]:
            verify_binary(self.binary)
        if pins["old"] == pins["target"]:
            if service:
                service.restart(self.binary)
            self.audit("unchanged")
            if receipt:
                write_record(self.journal, None)
            return

        # Write ahead of even the first hard link. A crash during preparation
        # leaves a cleanup-only record, never an intent with incomplete pins.
        tx = {"phase": "cleanup", "pins": pins, "request_id": request_id, "receipt": receipt}
        write_record(self.journal, tx)
        for name, source in sources.items():
            if pins[name]:
                os.link(source, self.pins[name], follow_symlinks=False)
        sync_dir(self.root)
        tx["phase"] = "rollback" if candidate == self.previous else "install"
        write_record(self.journal, tx)
        try:
            self.audit("switching", candidate=snapshot(self.pins["target"]))
            self._publish(tx)
            self.audit("switched")
            if service:
                service.restart(self.binary)
            self.audit("verified")
        except Exception as error:
            tx["phase"] = "restore"
            write_record(self.journal, tx)
            self._restore(tx)
            self._finish_switch(tx)
            if pins["old"]:
                self.audit("restored", cause=type(error).__name__)
                if service:
                    try:
                        service.restart(self.binary)
                    except Exception as recovery_error:
                        self.audit("recovery_failed", cause=type(recovery_error).__name__)
                        raise DeployError("previous executable restored; daemon recovery failed") from recovery_error
            raise DeployError("deployment failed; previous executable retained where available") from error
        self._finish_switch(tx)

    def install(self, archive: Path, checksum: str, commit: str, service: Service | None = None) -> None:
        with self.locked() as receipt:
            self.audit("install_requested", commit=commit, archive_sha256=checksum,
                       service=getattr(service, "name", None))
            try:
                candidate = self._stage(archive, checksum, commit)
                self._activate(candidate, service, receipt=receipt)
            except Exception as error:
                self.audit("install_failed", cause=type(error).__name__)
                raise

    def rollback(self, service: Service | None = None, *, request_id: str | None = None) -> None:
        if not valid_request(request_id):
            raise DeployError("invalid rollback request id")
        with self.locked() as receipt:
            self.audit("rollback_requested", service=getattr(service, "name", None))
            if receipt and receipt["request_id"] == request_id:
                if (receipt["current"], receipt["previous"]) != (file_id(self.binary), file_id(self.previous)):
                    raise DeployError("rollback receipt no longer matches deployment")
                verify_binary(self.binary)
                if service:
                    service.restart(self.binary)
                self.audit("rollback_confirmed")
                # Without a supplied key only the first retry confirms recovery.
                if request_id is None:
                    write_record(self.journal, None)
                return
            self._activate(self.previous, service, receipt=receipt, request_id=request_id)

    def _protected(self) -> set[str]:
        if not self.current.is_symlink() or os.readlink(self.current) != "entry":
            raise DeployError("prune requires a managed current entry")
        current = file_id(self.binary)
        if not current:
            raise DeployError("prune requires a current executable")
        previous = file_id(self.previous)
        if previous:
            elf_info(self.previous)
            return {current, previous}
        return {current}

    def _prune_plan(self, version: Path) -> dict:
        directory = file_id(version, directory=True)
        if not VERSION_NAME.fullmatch(version.name) or not directory:
            raise DeployError("unexpected object in managed versions")
        members = {path.name: file_id(path) for path in version.iterdir()}
        if members.keys() not in (REQUIRED, LIMITS.keys()) or any(
                not identity or not 0 < (version / name).stat().st_size <= LIMITS[name]
                for name, identity in members.items()):
            raise DeployError("unexpected object in managed version")
        check_build(version / "BUILD.txt", version.name[:40])
        elf_info(version / BINARY)  # inspect, never execute retired binaries
        return {"version": version.name, "directory": directory, "members": members}

    def _recover_prune(self) -> None:
        plan = read_record(self.prune_journal)
        directory = file_id(self.trash, directory=True)
        if plan is None and directory is None:
            return
        if not (plan and set(plan) == {"version", "directory", "members"}
                and isinstance(plan["version"], str) and VERSION_NAME.fullmatch(plan["version"])
                and valid_id(plan["directory"]) and isinstance(plan["members"], dict)
                and plan["members"].keys() in (REQUIRED, LIMITS.keys())
                and all(valid_id(value) for value in plan["members"].values())):
            raise DeployError("unrecognized prune record or trash")
        # No trash means we stopped before rename or after rmdir. Never
        # recursively delete (or resume deleting from) a live version path.
        if directory is not None:
            members = plan["members"]
            if (directory != plan["directory"] or file_id(self.versions / plan["version"], directory=True)
                    or members[BINARY] in self._protected()):
                raise DeployError("prune target changed or is protected")
            remaining = list(self.trash.iterdir())
            if any(path.name not in members or file_id(path) != members[path.name] for path in remaining):
                raise DeployError("unexpected object in prune trash")
            # Also persist the isolation rename when resuming immediately after it.
            sync_dir(self.versions)
            sync_dir(self.root)
            for path in remaining:
                path.unlink()
            sync_dir(self.trash)
            self.trash.rmdir()
            sync_dir(self.root)
        write_record(self.prune_journal, None)

    def prune(self, keep: int = 2) -> list[str]:
        if keep < 0:
            raise DeployError("keep must be nonnegative")
        with self.locked():
            protected = self._protected()
            verify_binary(self.binary)
            # Validate the entire inventory, even kept versions, before deleting anything.
            plans = [(path, self._prune_plan(path)) for path in self.versions.iterdir()]
            plans.sort(key=lambda item: item[0].stat().st_mtime_ns, reverse=True)
            removed = []
            for version, plan in plans[keep:]:
                if plan["members"][BINARY] in protected:
                    continue
                write_record(self.prune_journal, plan)
                os.rename(version, self.trash)
                self._recover_prune()
                removed.append(version.name)
            self.audit("pruned", removed=removed)
            return removed


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    sub = parser.add_subparsers(dest="action", required=True)
    for action in ("install", "rollback"):
        command = sub.add_parser(action)
        if action == "install":
            command.add_argument("--archive", type=Path, required=True)
            command.add_argument("--sha256", required=True)
            command.add_argument("--commit", required=True)
        else:
            command.add_argument("--request-id", help="reuse for retries until the next install or distinct rollback")
        command.add_argument("--service")
        command.add_argument("--home", type=Path)
        command.add_argument("--user", action="store_true")
    sub.add_parser("inspect")
    sub.add_parser("prune").add_argument("--keep", type=int, default=2)
    args = parser.parse_args()
    deployment = Deployment(args.root)
    try:
        service = None
        if getattr(args, "service", None):
            if args.home is None:
                parser.error("--service requires explicit --home for daemon health checks")
            service = Service(args.service, args.home, user=args.user)
        if args.action == "install":
            deployment.install(args.archive, args.sha256, args.commit, service)
        elif args.action == "rollback":
            deployment.rollback(service, request_id=args.request_id)
        elif args.action == "prune":
            deployment.prune(args.keep)
        else:
            with deployment.locked():
                print(json.dumps(deployment.audit("inspect"), indent=2))
    except (DeployError, OSError, tarfile.TarError, ValueError, subprocess.SubprocessError) as error:
        parser.exit(1, f"deployment failed: {type(error).__name__}: {error}\n")


if __name__ == "__main__":
    main()
