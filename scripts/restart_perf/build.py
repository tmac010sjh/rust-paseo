"""Bind formal measurements to locked Rust inputs and private executable copies."""
from hashlib import file_digest, sha256
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import tarfile

from fixture import check

BASE = "8e99a3396d1c3709b78750ecb70c98d4bdb6d875"
ROOT = Path(__file__).resolve().parents[2]
INPUTS = ("Cargo.toml", "Cargo.lock", "crates")
PIN_COMMIT = "e6c5d871bda0c6e77bf67b490b521b0c53846158"
PIN = Path(__file__).resolve().parent / ".local/round4/candidate"
TARGET = Path("/home/ubuntu/ws/project/rust-paseo/target/shared-dev")
BUILD = ["cargo", "build", "--offline", "--locked", "--release", "-p", "paseo-cli", "--bin", "rust-paseo",
         "--target-dir", str(TARGET), "--message-format=json"]


def git(*args):
    return subprocess.check_output(["git", *args], cwd=ROOT, timeout=60, stderr=subprocess.DEVNULL)


def source(rev):
    tree = git("ls-tree", rev, "--", *INPUTS)
    check(len(tree.splitlines()) == len(INPUTS), "missing build inputs")
    return sha256(tree).hexdigest()


def revision():
    check(not git("status", "--porcelain", "--untracked-files=all", "--", *INPUTS), "dirty build inputs")
    return git("rev-parse", "HEAD").decode().strip()


def digest(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def build(source_dir, dest):
    cargo = Path(shutil.which("cargo") or "").resolve()
    check(cargo.parent.name == "build-queue", "queued cargo required")
    check(not any(name.endswith("RUSTFLAGS") or name.startswith("CARGO_PROFILE_RELEASE_")
                  for name in os.environ), "nonstandard release flags")
    env = dict(os.environ, CARGO_INCREMENTAL="0", CARGO_BUILD_JOBS="3")
    result = subprocess.run(BUILD, cwd=source_dir, env=env, stdout=subprocess.PIPE, timeout=2700, check=True)
    events = [json.loads(line) for line in result.stdout.splitlines() if line.startswith(b"{")]
    emitted = [event for event in events if event.get("reason") == "compiler-artifact"
               and event.get("executable") and event["target"]["name"] == "rust-paseo"]
    check(len(emitted) == 1 and events[-1].get("success") is True, "missing Cargo product")
    artifact = emitted[0]
    check(Path(artifact["manifest_path"]) == source_dir / "crates/paseo-cli/Cargo.toml"
          and artifact["profile"]["opt_level"] == "3" and not artifact["profile"]["test"],
          "wrong package or profile")
    path = Path(artifact["executable"])
    check(path == TARGET / "release/rust-paseo" and not path.is_symlink(), "unexpected executable path")
    # Open a single inode even if another queued build replaces the shared link.
    with path.open("rb") as src, dest.open("xb") as dst:
        check(str(source_dir / "crates/paseo-cli/src/") in path.with_suffix(".d").read_text(),
              "different checkout in Cargo dependencies")
        shutil.copyfileobj(src, dst)
        check(os.path.samestat(os.fstat(src.fileno()), path.stat()), "shared executable replaced")
    dest.chmod(0o500)
    return digest(dest)


def pin_metadata(inputs):
    # Resolve the original queued build from immutable Git, never from a mutable report.
    record = json.loads(git("show", PIN_COMMIT + ":scripts/restart_perf/evidence/round4.json"))["products"]
    check(record["base"] == BASE and record["comparison"] == "A/A" and record["build"] == BUILD
          and source(record["head"]) == inputs == source(BASE)
          and record["inputs"] == {"A": inputs, "B": inputs}
          and record["binary"]["A"] == record["binary"]["B"], "pinned build provenance mismatch")
    return {"commit": PIN_COMMIT, "build_head": record["head"], "sha256": record["binary"]["B"]}


def copy_pin(path, dest, pin):
    check(not path.is_symlink() and path.is_file(), "not a regular release pin")
    with path.open("rb") as src, dest.open("xb") as dst:
        shutil.copyfileobj(src, dst)
    actual = digest(dest)
    check(actual == pin["sha256"], "pinned release digest mismatch")
    dest.chmod(0o500)
    return actual


def products(directory):
    head = revision()
    baseline, candidate = source(BASE), source(head)
    paths = {"A": directory / "reference", "B": directory / "candidate"}
    pin = None
    if baseline == candidate:
        paths["A"] = paths["B"]
        if PIN.is_symlink() or PIN.exists():
            pin = pin_metadata(candidate)
            a = b = copy_pin(PIN, paths["B"], pin)
        else:
            a = b = build(ROOT, paths["B"])
    else:
        archived = directory / "baseline"
        archived.mkdir()
        with tarfile.open(fileobj=io.BytesIO(git("archive", BASE, *INPUTS))) as archive:
            archive.extractall(archived, filter="data")
        a = build(archived, paths["A"])
        b = build(ROOT, paths["B"])
    check(head == revision(), "checkout changed during build")
    info = dict(base=BASE, head=head, inputs={"A": baseline, "B": candidate},
                comparison="A/A" if baseline == candidate else "A/B", binary={"A": a, "B": b}, build=BUILD)
    if pin is not None:
        info["pinned_release"] = pin
    return info, paths
