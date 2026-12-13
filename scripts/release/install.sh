#!/usr/bin/env bash
set -Eeuo pipefail
umask 022
export PATH=/usr/bin:/bin

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
release_home=/var/lib/rust-paseo-release
build_user=rust-paseo-build
target_dir=/home/ubuntu/ws/project/rust-paseo/target/wt-main-release
rust_toolchain=$(readlink -f /home/ubuntu/ws/project/.tools/rustup/toolchains/stable-aarch64-unknown-linux-gnu)

if [[ $(id -u) -ne 0 ]]; then
  echo 'Run with sudo -n: scripts/release/install.sh' >&2
  exit 1
fi
if ! id "$build_user" >/dev/null 2>&1; then
  useradd --system --user-group --no-create-home --home-dir /nonexistent --shell /usr/sbin/nologin "$build_user"
fi
[[ -x "$rust_toolchain/bin/cargo" && -x /home/ubuntu/.local/bin/gh ]] || { echo 'Missing cargo or gh' >&2; exit 1; }
for cmd in git ssh python3 setpriv x86_64-linux-gnu-gcc x86_64-linux-gnu-ar curl dpkg-deb readelf rg; do
  command -v "$cmd" >/dev/null || { echo "Missing $cmd" >&2; exit 1; }
done
[[ -x /usr/x86_64-linux-gnu/lib/ld-linux-x86-64.so.2 ]]
for arch in aarch64 x86_64; do
  [[ -d "$rust_toolchain/lib/rustlib/$arch-unknown-linux-gnu/lib" ]]
done
[[ "$(readlink -m "$target_dir")" == "$target_dir" ]] || exit 1
if [[ ! -d "$target_dir/cargo/registry" ]]; then
  registry=/home/ubuntu/ws/project/.tools/cargo/registry
  [[ -d "$registry/cache" && -d "$registry/index" ]] || { echo 'Missing offline Cargo registry' >&2; exit 1; }
  install -d -o "$build_user" -g ubuntu -m 0750 "$target_dir" "$target_dir/cargo" "$target_dir/cargo/registry"
  cp -R --no-preserve=ownership "$registry/cache" "$registry/index" "$target_dir/cargo/registry/"
  chown -R "$build_user":ubuntu "$target_dir/cargo/registry"
fi
[[ $(stat -c %U "$target_dir") == "$build_user" ]] || { echo 'Unexpected cache owner' >&2; exit 1; }

# The controller owns state and the mirror. Only the publisher needs traversal to the out directory.
install -d -o root -g ubuntu -m 0710 "$release_home"
install -d -o root -g ubuntu -m 2710 "$release_home/jobs"
install -d -o root -g root -m 0755 /etc/rust-paseo-release
install -d -o root -g root -m 0755 /usr/local/libexec/rust-paseo-release

# Ubuntu resolute/universe arm64 Packages, authenticated via Ubuntu's signed InRelease.
# Keep the static emulator private to this job. No host package or binfmt changes.
qemu=/usr/local/libexec/rust-paseo-release/qemu-x86_64
qemu_sha=66a3c42b9275c8468c7b12305be1ded0264e332758bfb6c86e9a1cd476732a22
if [[ ! -x "$qemu" ]] || ! printf '%s  %s\n' "$qemu_sha" "$qemu" | sha256sum --check --status; then
  tmp=$(mktemp -d)
  trap 'rm -rf "$tmp"' EXIT
  curl -q --fail --silent --show-error --max-time 120 --retry 2 -o "$tmp/qemu.deb" \
    https://ports.ubuntu.com/ubuntu-ports/pool/universe/q/qemu/qemu-user_10.2.1+ds-1ubuntu3_arm64.deb
  printf '92161a53740f6e18ad3aaee754ba06c80cc3c95ac09ccdcf2078ac547c8a61df  %s\n' "$tmp/qemu.deb" | sha256sum -c
  dpkg-deb --fsys-tarfile "$tmp/qemu.deb" | tar -xOf - ./usr/bin/qemu-x86_64 >"$tmp/qemu"
  printf '%s  %s\n' "$qemu_sha" "$tmp/qemu" | sha256sum -c
  install -m 0755 "$tmp/qemu" "$qemu"
fi
install -m 0755 "$repo_root/scripts/release/release.py" /usr/local/libexec/rust-paseo-release/release.py
install -m 0755 "$repo_root/scripts/release/build.sh" /usr/local/libexec/rust-paseo-release/build.sh
install -m 0644 "$repo_root/scripts/release/rust-paseo-main-release.service" /etc/systemd/system/rust-paseo-main-release.service
install -m 0644 "$repo_root/scripts/release/rust-paseo-main-release.timer" /etc/systemd/system/rust-paseo-main-release.timer

python3 - "$rust_toolchain" "$target_dir" "$release_home" <<'PY'
import json, pathlib, sys
rust_toolchain, target_dir, root = sys.argv[1:]
config = {
    "mirror": f"{root}/repo.git",
    "remote": "git@github.com:tmac010sjh/rust-paseo.git",
    "git_home": "/home/ubuntu",
    "gh": "/home/ubuntu/.local/bin/gh",
    "gh_config_dir": "/home/ubuntu/.config/gh",
    "github_repo": "tmac010sjh/rust-paseo",
    "state": f"{root}/state.json",
    "lock": f"{root}/release.lock",
    "jobs_dir": f"{root}/jobs",
    "build_user": "rust-paseo-build",
    "target_dir": target_dir,
    "toolchain_dir": rust_toolchain,
}
p = pathlib.Path("/etc/rust-paseo-release/config.json")
if p.exists():
    old = json.loads(p.read_text())
    if old.get("github_repo") != config["github_repo"]:
        raise SystemExit("existing release configuration targets a different repository")
p.write_text(json.dumps(config, indent=2) + "\n")
p.chmod(0o644)
PY

if [[ ! -d "$release_home/repo.git" ]]; then
  git init -q --bare --initial-branch=main "$release_home/repo.git"
  chmod 0700 "$release_home/repo.git"
  git -C "$release_home/repo.git" remote add origin git@github.com:tmac010sjh/rust-paseo.git
fi
[[ $(stat -c %U "$release_home/repo.git") == root ]] || { echo 'Unexpected mirror owner' >&2; exit 1; }

python3 -m py_compile /usr/local/libexec/rust-paseo-release/release.py
systemd-analyze verify /etc/systemd/system/rust-paseo-main-release.service /etc/systemd/system/rust-paseo-main-release.timer
systemctl daemon-reload
if [[ ! -f "$release_home/state.json" ]]; then
  /usr/bin/python3 /usr/local/libexec/rust-paseo-release/release.py init
fi
systemctl enable --now rust-paseo-main-release.timer
systemctl start rust-paseo-main-release.service
systemctl --no-pager --full status rust-paseo-main-release.timer
