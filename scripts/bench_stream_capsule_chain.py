#!/usr/bin/env python3
"""Reproduce the real Local C2 comparison from an immutable git baseline."""
import argparse
import io
import os
from pathlib import Path
import shutil
import subprocess
import tarfile
import tempfile

ROOT = Path(__file__).resolve().parent.parent
SLOT = Path("/home/ubuntu/ws/project/rust-paseo/target/experiments/pi-parallel-dev/live/swarm-target/rp-4b-high-concurrency-bench__slot_C")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", default="0b86c79f")
    parser.add_argument("--events", type=int, default=800)
    parser.add_argument("--pairs", type=int, default=3)
    parser.add_argument("--output", type=Path, default=ROOT / "target/battle-c/chain.json")
    args = parser.parse_args()
    env = dict(os.environ, CARGO_INCREMENTAL="0", CARGO_TARGET_DIR=str(SLOT))
    binaries = SLOT / "battle-c"
    binaries.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="battle-c-before-") as directory:
        before = Path(directory)
        archive = subprocess.check_output(["git", "archive", args.baseline], cwd=ROOT)
        with tarfile.open(fileobj=io.BytesIO(archive)) as files:
            files.extractall(before, filter="data")
        example = Path("crates/paseo-daemon/examples/stream_capsule_chain_bench.rs")
        shutil.copy2(ROOT / example, before / example)
        # Reuse byte-identical, unchanged dependencies in the slot cache. Only
        # daemon/relay are changed by C2; both come from the immutable baseline.
        manifest = before / "Cargo.toml"
        text = manifest.read_text()
        start = text.index("members = [")
        end = text.index("]\n", start) + 2
        text = text[:start] + 'members = ["crates/paseo-daemon", "crates/paseo-relay"]\n' + text[end:]
        for crate in ("protocol", "storage", "git", "pty", "providers"):
            for tracked in subprocess.check_output(["git", "ls-files", f"crates/paseo-{crate}"], cwd=ROOT, text=True).splitlines():
                baseline_bytes = subprocess.check_output(["git", "show", f"{args.baseline}:{tracked}"], cwd=ROOT)
                if baseline_bytes != (ROOT / tracked).read_bytes():
                    raise RuntimeError(f"baseline dependency differs: {tracked}")
            text = text.replace(f'path = "crates/paseo-{crate}"', f'path = "{ROOT}/crates/paseo-{crate}"')
        manifest.write_text(text)
        command = ["cargo", "build", "--release", "-j", "2", "-p", "paseo-daemon", "--example", "stream_capsule_chain_bench"]
        subprocess.run(command, cwd=before, env=env, check=True)
        shutil.copy2(SLOT / "release/examples/stream_capsule_chain_bench", binaries / "before")
    subprocess.run(command, cwd=ROOT, env=env, check=True)
    shutil.copy2(SLOT / "release/examples/stream_capsule_chain_bench", binaries / "after")
    subprocess.run(["python3", str(ROOT / "scripts/bench_stream_capsule.py"), "--chain-before", str(binaries / "before"), "--chain-after", str(binaries / "after"), "--events", str(args.events), "--pairs", str(args.pairs), "--output", str(args.output)], cwd=ROOT, env=env, check=True)


if __name__ == "__main__":
    main()
