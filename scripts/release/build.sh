#!/usr/bin/env bash
set -Eeuo pipefail

sha=${1:?expected full source SHA}
[[ "$sha" =~ ^[0-9a-f]{40}$ ]] || { echo 'invalid full source SHA' >&2; exit 2; }
out=/workspace/out
: "${CARGO_TARGET_DIR:?CARGO_TARGET_DIR must name the isolated disk cache}"
[[ "${CARGO_INCREMENTAL:-}" == 0 ]] || { echo 'CARGO_INCREMENTAL must be 0' >&2; exit 2; }
[[ "$CARGO_TARGET_DIR" == /home/ubuntu/ws/project/rust-paseo/target/wt-main-release ]] || exit 2
[[ $(id -un) == rust-paseo-build && ! -e /home/ubuntu/.ssh && ! -e /home/ubuntu/.config/gh && ! -e /home/ubuntu/.paseo ]] || exit 2
[[ -z ${SSH_AUTH_SOCK:-}${GH_TOKEN:-}${GITHUB_TOKEN:-} ]] || exit 2
scratch=$(mktemp -d /tmp/rust-paseo-build.XXXXXX)
trap 'rm -rf "$scratch"' EXIT
export HOME="$scratch/home" PASEO_HOME="$scratch/paseo-home" LC_ALL=C
mkdir -p "$HOME" "$PASEO_HOME"
echo 'Isolated build account and private home verified'
if [[ ${2:-} != --verify-only ]]; then
  for arch in x86_64 aarch64; do
    target=$arch-unknown-linux-gnu
    cargo build --frozen --release -p paseo-cli --bin rust-paseo --target "$target"
    mkdir -p "$scratch/stage"
    install -m 0755 "$CARGO_TARGET_DIR/$target/release/rust-paseo" "$scratch/stage/rust-paseo"
    printf 'Source commit: %s\nTarget: %s\n' "$sha" "$target" >"$scratch/stage/BUILD.txt"
    tar -C "$scratch/stage" -czf "$out/rust-paseo-linux-$arch.tar.gz" rust-paseo BUILD.txt
  done
  (cd "$out" && sha256sum rust-paseo-linux-{aarch64,x86_64}.tar.gz >SHA256SUMS)
fi

cd "$out"
sha256sum rust-paseo-linux-{aarch64,x86_64}.tar.gz | cmp - SHA256SUMS
sha256sum --strict -c SHA256SUMS
verify_package() {
  local name=$1 machine=$2
  local target=$name-unknown-linux-gnu staging="$scratch/package-$name" archive="rust-paseo-linux-$name.tar.gz"
  mkdir -p "$staging"
  [[ $(tar -tzf "$archive") == $'rust-paseo\nBUILD.txt' ]]
  tar -xzf "$archive" -C "$staging" --no-same-owner
  [[ -f "$staging/rust-paseo" && ! -L "$staging/rust-paseo" && -f "$staging/BUILD.txt" && ! -L "$staging/BUILD.txt" ]]
  printf 'Source commit: %s\nTarget: %s\n' "$sha" "$target" | cmp - "$staging/BUILD.txt"
  echo "Verified $archive from $sha"
  readelf -h "$staging/rust-paseo" | rg "Machine: +$machine$"
  local -a runner=()
  if [[ "$target" == x86_64-unknown-linux-gnu ]]; then
    runner=(/usr/local/libexec/rust-paseo-release/qemu-x86_64 -L /usr/x86_64-linux-gnu)
  fi
  runner+=("$staging/rust-paseo")
  "${runner[@]}" --version >"$scratch/version-$name.txt"
  "${runner[@]}" --help >"$scratch/help-$name.txt"
  rg '^rust-paseo ' "$scratch/version-$name.txt"
  rg -q 'Usage:' "$scratch/help-$name.txt"
  echo "$target --version and --help passed"
}

verify_package aarch64 AArch64
verify_package x86_64 'Advanced Micro Devices X86-64'
