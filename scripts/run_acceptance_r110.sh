#!/usr/bin/env bash
# P1 acceptance: the detached driver, not the waiting terminal, owns the queue slot.
set -euo pipefail
umask 077
script=$(realpath "$0")
cd "$(dirname "$script")/.."
[[ -f Cargo.toml ]] || exit 125
art=$PWD/target/perf-1-protocol-fast-path
mkdir -p "$art"
prefix=$art/acceptance-r110
profile=()
test_flags=(--release)
if [[ ${1:-} == --dev ]]; then
    shift
    profile=(--dev)
    test_flags=()
    prefix+=-dev
fi
lock=$art/acceptance-r110.lock

# Only atomic, complete records count. A failed test precludes running Clippy.
status() {
    local stage rc missing=125
    if ! flock -n 9; then
        [[ $(<"$lock") == "$prefix" ]] || return 75
        missing=75
    fi
    for stage in tests clippy; do
        [[ -f $prefix-$stage.exit ]] || return "$missing"
        read -r rc <"$prefix-$stage.exit" || return 125
        [[ $rc =~ ^(0|[1-9][0-9]{0,2})$ && $rc -le 255 ]] || return 125
        if ((rc)); then return "$rc"; fi
    done
}

run_stage() {
    local stage=$1 rc=0
    shift
    cargo "$@" >"$prefix-$stage.log" 2>&1 || rc=$?
    printf '%s\n' "$rc" >"$prefix-$stage.exit.tmp"
    mv "$prefix-$stage.exit.tmp" "$prefix-$stage.exit"
    return "$rc"
}

if [[ ${1:-} == --driver ]]; then
    # FD 9 is inherited across setsid. Do not accept a direct, unlocked invocation.
    [[ /proc/$$/fd/9 -ef $lock ]] && flock -n 9 || exit 125
    echo $$ >"$prefix-driver.pid"
    export CARGO_HOME=${CARGO_HOME:-$HOME/.cargo} RUSTUP_HOME=${RUSTUP_HOME:-$HOME/.rustup}
    home=$(mktemp -d "$art/home.XXXXXX")
    trap 'rm -rf -- "$home"' EXIT
    export HOME=$home PASEO_HOME=$home/.paseo RUST_TEST_THREADS=1
    if [[ ${#profile[@]} != 0 ]]; then
        export CARGO_INCREMENTAL=1 RUST_PASEO_ISOLATE_HEAVY_WORKTREES=0
    else
        export CARGO_INCREMENTAL=0
    fi
    packages=(--locked -p paseo-protocol -p paseo-providers -j 2)
    run_stage tests test "${test_flags[@]}" "${packages[@]}"
    run_stage clippy clippy "${packages[@]}" --all-targets -- -D warnings
    exit 0
fi

exec 9>>"$lock"
case ${1:---wait} in
    --status) status; exit 0 ;;
    --start|--wait) ;;
    *) echo "usage: $0 [--dev] [--start|--wait|--status]" >&2; exit 2 ;;
esac
if flock -n 9; then
    rm -f -- "$prefix-tests.exit" "$prefix-clippy.exit" "$prefix-driver.pid"
    printf '%s\n' "$prefix" >"$lock"
    nohup setsid bash "$script" "${profile[@]}" --driver </dev/null >"$prefix-driver.log" 2>&1 &
elif [[ $(<"$lock") != "$prefix" ]]; then
    # Do not mistake a concurrent run of the other profile for our submission.
    exit 75
fi
[[ ${1:-} != --start ]] || exit 0
# Wait on a new open-file description so only the driver holds the original lock.
exec 9>>"$lock"
flock 9
status
