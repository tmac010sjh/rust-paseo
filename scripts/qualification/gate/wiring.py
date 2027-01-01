"""Structural checks for the public release entry point, including ordered actions."""
from __future__ import annotations

import inspect
from pathlib import Path
import sys
import sysconfig
import unittest

from evidence import ARCHES, ARTIFACTS, OUTPUTS, ROOT, SUITES, WORKFLOW, GateError, output_name, require, write_record
from sources import FULL_NODE, SCRIPT_EXTENSIONS, YAML_VERSION

GATE = "python3 -B scripts/qualification/gate/verify.py"
BATCH = "${{ env.BATCH }}-"
ARCH = "${{ matrix.arch }}"
SUITE = "${{ matrix.suite }}"
SHA = "${{ github.sha }}"
NEEDS = {"GATE_NEEDS": "${{ toJSON(needs) }}"}


def load(path: Path = ROOT / WORKFLOW, *, locked_yaml: bool = False) -> dict:
    try:
        import yaml
    except ImportError as error:
        raise GateError("install scripts/qualification/gate/requirements.txt for YAML audit") from error
    if locked_yaml:
        expected = Path(sysconfig.get_path("purelib")) / "yaml/__init__.py"
        require(sys.prefix != sys.base_prefix and Path(yaml.__file__).resolve() == expected
                and yaml.__version__ == YAML_VERSION, f"expected locked PyYAML {YAML_VERSION} in this virtual environment")

    # Keep the Actions 'on' key a string. Don't let a later duplicate overwrite
    # a reviewed job, condition, permission or step input during parsing.
    class Loader(yaml.BaseLoader):
        def construct_mapping(self, node, deep=False):
            mapping = super().construct_mapping(node, deep)
            require(len(mapping) == len(node.value), "duplicate workflow key")
            return mapping

    try:
        return yaml.load(path.read_text(encoding="utf-8"), Loader=Loader)
    except yaml.YAMLError as error:
        raise GateError("invalid candidate workflow YAML") from error


def checkout(*, history=False) -> dict:
    options = {"ref": SHA, "persist-credentials": "false"}
    if history:
        options["fetch-depth"] = "0"
    return {"uses": "actions/checkout@v6", "with": options}


def download(name: str, path: str) -> dict:
    return {"uses": "actions/download-artifact@v8", "with": {
        "name": BATCH + name, "path": path, "digest-mismatch": "error"}}


def upload(name: str, path: str, **options) -> dict:
    return {"uses": "actions/upload-artifact@v7", "with": {
        "name": BATCH + name, "path": path, "if-no-files-found": "error", "retention-days": "1", **options}}


def steps(job: dict, expected: list[dict], label: str) -> None:
    actual = job["steps"]
    require(len(actual) == len(expected), f"{label}: missing or unexpected step")
    for index, (step, wanted) in enumerate(zip(actual, expected), 1):
        # Names are just labels. Verify actual execution and order, not substrings
        # or comments. This also rejects 'if', shell overrides and ignore-error flags.
        content = {k: v for k, v in step.items() if k != "name"}
        if "run" in content:
            content["run"] = content["run"].rstrip("\n")
        require(content == wanted, f"{label}: invalid step {index} ({wanted.get('uses', 'run')})")


def verify_layout(doc: dict) -> None:
    require(set(doc) == {"name", "on", "permissions", "jobs", "env"}, "unexpected workflow defaults")
    events = doc["on"]
    require(set(events) == {"push", "workflow_dispatch"} and events["workflow_dispatch"] == "",
            "expected push and manual triggers")
    push = events["push"]
    require(set(push) == {"branches", "tags", "paths"} and push["branches"] == ["main"]
            and push["tags"] == ["v*"], "incorrect release refs")
    paths = {WORKFLOW, ".github/scripts/**", "scripts/**", FULL_NODE, "tests/**", "crates/**", "**/*.rs", "sdk/**", "vendor/**",
             "Cargo.lock", "Cargo.toml", ".cargo/**", ".gitignore", ".gitattributes", "rust-toolchain*", "LICENSE", "NOTICE",
             "docs/prd/rp-13a-release-gate.md", "docs/prd/bug-*.md"}
    paths.add("**/_rust-paseo")
    for suffix in SCRIPT_EXTENSIONS:
        paths.add("**/*." + "".join(f"[{c}{c.upper()}]" for c in suffix[1:]))
    require(paths <= set(push["paths"]) and not any(p.startswith("!") for p in push["paths"]),
            "missing or excluded candidate input paths")
    require(doc["permissions"] == {"contents": "read"}, "default permissions must be read-only")
    require(doc["env"] == {"BATCH": "candidate-${{ github.run_id }}-${{ github.run_attempt }}",
                           "PUSH_DELETED": "${{ toJSON(github.event.deleted) }}",
                           "PYTHONHOME": "", "PYTHONPATH": "", "PYTHONNOUSERSITE": "1",
                           "CARGO_TERM_COLOR": "always", "CARGO_INCREMENTAL": "0"}, "invalid workflow environment")
    jobs = doc["jobs"]
    chain = ["build", "qualify", "admit", "publish"]
    require(set(jobs) == {*chain, "withdraw"}, "unexpected candidate jobs")
    # Cleanup is a terminal sibling. It cannot grant admission, check out
    # candidate code, receive contents access or operate on another attempt.
    cleanup = jobs["withdraw"]
    require({k: v for k, v in cleanup.items() if k != "steps"} == {
        "needs": chain, "runs-on": "ubuntu-24.04", "timeout-minutes": "5",
        "permissions": {"actions": "write"},
        "if": "always() && (needs.admit.result != 'success' || needs.publish.result == 'failure' || needs.publish.result == 'cancelled')",
    } and "steps" in cleanup, "invalid candidate withdrawal")
    steps(cleanup, [{"env": {"GH_TOKEN": "${{ github.token }}"}, "run": WITHDRAW}], "withdraw")
    for i, name in enumerate(chain):
        job = jobs[name]
        keys = {"runs-on", "steps", "timeout-minutes"}
        if i:
            keys.update(["if", "needs"])
            require(job["needs"] == ("build" if i == 1 else chain[:i]), f"{name}: wrong dependencies")
            condition = "success()" + "".join(f" && needs.{dep}.result == 'success'" for dep in chain[:i])
            if name == "publish":
                condition += " && needs.admit.outputs.evidence != '' && vars.RUST_PASEO_PUBLISH == 'enabled'"
            require(job["if"] == condition, f"{name}: unexpected success condition")
        if name == "publish":
            keys.update(["permissions", "concurrency"])
            require(job["permissions"] == {"contents": "write"}, "invalid publisher permissions")
            require(job["concurrency"] == {"group": "rust-paseo-publish", "cancel-in-progress": "false"},
                    "publisher must be serialized")
        if name == "admit":
            keys.add("outputs")
            require(job["outputs"] == {"evidence": "${{ steps.admission.outputs.evidence }}"},
                    "admission fingerprint not forwarded")
        if name in ("build", "qualify"):
            keys.update(["name", "strategy", "outputs"])
            outputs = {key: "${{ steps.receipt.outputs." + key + " }}" for key in map(output_name, OUTPUTS[name])}
            require(job.get("outputs") == outputs, f"{name}: missing or misrouted matrix outputs")
            rows = [{"os": os_name, "arch": arch} for arch, os_name in ARCHES.items()]
            if name == "qualify":
                rows = [dict(row, suite=suite) for row in rows for suite in SUITES]
            require(job["strategy"] == {"fail-fast": "false", "matrix": {"include": rows}},
                    f"{name}: incorrect native matrix")
            require(job["runs-on"] == "${{ matrix.os }}", f"{name}: runner is not bound to matrix")
        else:
            require(job["runs-on"] == "ubuntu-24.04", f"{name}: unexpected runner")
        require(set(job) == keys, f"{name}: unexpected permissions or job options")

    sources = {"run": GATE + " verify-clean-checkout"}
    rust = {"uses": "dtolnay/rust-toolchain@stable"}
    steps(jobs["build"], [
        {"run": EVENT_GUARD}, checkout(), {"run": AUDIT}, rust,
        {"uses": "Swatinem/rust-cache@v2", "with": {"key": f"release-{ARCH}-unknown-linux-gnu"}},
        {"id": "receipt", "env": {"ARCH": ARCH}, "run": BUILD},
        upload("package-" + ARCH, "package/", **{"compression-level": "0"}),
    ], "build")
    steps(jobs["qualify"], [
        checkout(), {"run": GATE + " verify-suite-sources --suite " + SUITE},
        download("package-" + ARCH, "${{ runner.temp }}/candidate-input"),
        {**rust, "with": {"components": "rustfmt, clippy"}},
        {"uses": "actions/setup-node@v6", "if": "matrix.suite == 'full'",
         "with": {"node-version-file": "scripts/qualification/full/.node-version", "package-manager-cache": "false"}},
        {"uses": "actions/setup-node@v6", "if": "matrix.suite != 'full'",
         "with": {"node-version": "22", "package-manager-cache": "false"}},
        {"id": "receipt", "env": {"ARCH": ARCH, "PRODUCT_CASES_ORACLE": "npm", **NEEDS}, "run": QUALIFY},
        upload(f"checks-{ARCH}-{SUITE}", "${{ runner.temp }}/evidence.json"),
    ], "qualify")
    downloads = [download(key, f"inputs/{key}") for key in ARTIFACTS]
    steps(jobs["admit"], [
        checkout(), sources, *downloads,
        {"id": "admission", "env": NEEDS, "run": ADMIT},
    ], "admit")
    steps(jobs["publish"], [
        checkout(history=True), sources, *downloads,
        {"id": "verified", "env": NEEDS,
         "run": RECHECK},
        {"env": {**NEEDS, "GATE_ASSETS": "${{ steps.verified.outputs.assets }}",
                 "PUBLISH_STATE": "${{ vars.RUST_PASEO_PUBLISH }}", "GH_TOKEN": "${{ github.token }}"},
         "run": PUBLISH},
    ], "publish")


# Reviewed shell commands, including the fail-fast boundary. A substring test
# would accept a commented-out suite, `|| true` or a repack after qualification.
WITHDRAW = r'''set -euo pipefail
api="repos/$GITHUB_REPOSITORY/actions"
ids=$(gh api --paginate "$api/runs/$GITHUB_RUN_ID/artifacts?per_page=100" \
  --jq '.artifacts[] | select(.name | startswith(env.BATCH + "-")) | .id')
for id in $ids; do
  gh api -X DELETE "$api/artifacts/$id" --silent
  echo "Removed candidate artifact $id"
done'''

ADMIT = r'''set -euo pipefail
receipt="$(mktemp "$RUNNER_TEMP/admission.XXXXXXXX")"
trap 'rm -f "$receipt"' EXIT
GITHUB_OUTPUT="$receipt" python3 -B scripts/qualification/gate/verify.py admit
reject_admission() { echo '::error::Invalid admission receipt' >&2; exit 1; }
[[ -f "$receipt" && ! -L "$receipt" ]] || reject_admission
IFS= read -r line < "$receipt" || reject_admission
[[ "$line" =~ ^evidence=[0-9a-f]{64}$ ]] || reject_admission
cmp -s "$receipt" - <<< "$line" || reject_admission
python3 -I -S -B scripts/qualification/gate/evidence.py --admission-receipt |
  cmp -s - <(printf '%s\n' "$line") || reject_admission
printf '%s\n' "$line" >> "$GITHUB_OUTPUT"'''

RECHECK = r'''set -euo pipefail
receipt="$(mktemp "$RUNNER_TEMP/recheck.XXXXXXXX")"
trap 'rm -f "$receipt"' EXIT
GITHUB_OUTPUT="$receipt" python3 -B scripts/qualification/gate/verify.py recheck
if [[ ! -f "$receipt" || -L "$receipt" ]] || ! IFS= read -r line < "$receipt" ||
   [[ ! "$line" =~ ^assets=[0-9a-f]{64}$ ]] || ! cmp -s "$receipt" - <<< "$line" ||
   ! python3 -I -S -B scripts/qualification/gate/evidence.py --asset-digest | cmp -s - <(printf '%s\n' "${line#assets=}"); then
  echo '::error::Invalid release asset receipt' >&2
  exit 1
fi
(cd dist && sha256sum --strict -c SHA256SUMS)
printf '%s\n' "$line" >> "$GITHUB_OUTPUT"'''

PUBLISH = r'''set -euo pipefail
check_dir="$(mktemp -d "$RUNNER_TEMP/asset-check.XXXXXXXX")"
trap 'rm -rf "$check_dir"' EXIT
receipt="$check_dir/sha256"
env -u GH_TOKEN python3 -B scripts/qualification/gate/verify.py check-assets --out "$receipt" >/dev/null
if [[ ! "$GATE_ASSETS" =~ ^[0-9a-f]{64}$ || ! -f "$receipt" || -L "$receipt" ]] ||
   ! cmp -s "$receipt" - <<< "$GATE_ASSETS" ||
   ! env -u GH_TOKEN python3 -I -S -B scripts/qualification/gate/evidence.py --asset-digest | cmp -s "$receipt" -; then
  echo '::error::Missing or mismatched asset verification' >&2
  exit 1
fi
bash .github/scripts/publish-candidate.sh'''

EVENT_GUARD = r'''set -euo pipefail
if [[ "$GITHUB_EVENT_NAME" != workflow_dispatch &&
      ( "$GITHUB_EVENT_NAME" != push || "${PUSH_DELETED:-}" != false ) ]]; then
  echo '::error::Expected a manual dispatch or a non-deletion push' >&2
  exit 1
fi
if [[ "$GITHUB_REF" != refs/heads/main && ! "$GITHUB_REF" =~ ^refs/tags/v[^/[:space:]]*$ ]]; then
  echo '::error::Release candidates require main or a v* tag' >&2
  exit 1
fi'''

BUILD = r'''set -euo pipefail
python3 -B scripts/qualification/gate/verify.py check-build --arch "$ARCH"
target="$ARCH-unknown-linux-gnu"
cargo build --locked --release -p paseo-cli --bin rust-paseo --target "$target"
mkdir "$RUNNER_TEMP/candidate-targets"
cargo metadata --locked --no-deps --format-version 1 --manifest-path Cargo.toml > "$RUNNER_TEMP/candidate-targets/rust.json"
cargo metadata --locked --no-deps --format-version 1 --manifest-path sdk/rust/Cargo.toml > "$RUNNER_TEMP/candidate-targets/sdk.json"
stage="$(mktemp -d)"
trap 'rm -rf "$stage"' EXIT
install -m 0755 "target/$target/release/rust-paseo" "$stage/rust-paseo"
install -m 0644 LICENSE NOTICE "$stage/"
printf 'Source commit: %s\nTarget: %s\nRef: %s\n' "$GITHUB_SHA" "$target" "$GITHUB_REF_NAME" > "$stage/BUILD.txt"
chmod 0644 "$stage/BUILD.txt"
mkdir package
archive="package/rust-paseo-linux-$ARCH.tar.gz"
tar -C "$stage" -czf "$archive" rust-paseo BUILD.txt LICENSE NOTICE
reject_package() { echo '::error::Invalid sealed package' >&2; exit 1; }
packed="$(sha256sum < "$archive" | cut -d ' ' -f 1)"
env -u GITHUB_OUTPUT python3 -B scripts/qualification/gate/verify.py build-digests \
  --arch "$ARCH" --metadata "$RUNNER_TEMP/candidate-targets" > "$stage/digests"
IFS= read -r before < "$stage/digests" || reject_package
[[ "$before" =~ ^[0-9a-f]{64}\ [0-9a-f]{64}$ ]] || reject_package
cmp -s "$stage/digests" - <<< "$before" || reject_package
[[ "${before%% *}" == "$packed" ]] || reject_package
GITHUB_OUTPUT="$stage/receipt" python3 -B scripts/qualification/gate/verify.py seal \
  --arch "$ARCH" --metadata "$RUNNER_TEMP/candidate-targets" --build-sha256 "${before#* }"
shopt -s dotglob nullglob
members=(package/*)
[[ ! -L package && ${#members[@]} == 2 ]] || reject_package
for file in "$archive" package/build.json "$stage/receipt"; do
  [[ -f "$file" && ! -L "$file" && -s "$file" ]] || reject_package
done
pin="$(sha256sum < package/build.json | cut -d ' ' -f 1)"
expected="package_${ARCH}=$pin"
cmp -s "$stage/receipt" - <<< "$expected" || reject_package
digest="$(sha256sum < "$archive" | cut -d ' ' -f 1)"
[[ "$before" == "$digest $pin" ]] || reject_package
printf '%s\n' "$expected" >> "$GITHUB_OUTPUT"'''

QUALIFY = r'''set -euo pipefail
if [[ '${{ matrix.suite }}' == 'full' ]]; then
  node_version="$(node --version)"
  expected_node="$(<scripts/qualification/full/.node-version)"
  if [[ "$node_version" != "v$expected_node" ]]; then
    echo 'full: Node runtime differs from .node-version' >&2
    exit 1
  fi
  sudo -n apt-get update
  sudo -n apt-get install -y --no-install-recommends fish zsh
  rustup toolchain install 1.100.1 --profile minimal --component llvm-tools-preview --no-self-update
  python3 -m venv "$RUNNER_TEMP/full-python"
  export PATH="$RUNNER_TEMP/full-python/bin:$PATH"
  python3 -m pip --isolated install --index-url https://pypi.org/simple --only-binary=:all: -r scripts/qualification/gate/requirements.txt
  python3 -B scripts/qualification/gate/verify.py verify-layout --locked-yaml
  for profile in oracle legacy; do
    npm ci --prefix "scripts/product_cases/catalog/$profile" --ignore-scripts --no-audit --no-fund --registry=https://registry.npmjs.org/
  done
fi
tmp="$(mktemp -d "$RUNNER_TEMP/qualification.XXXXXXXX")"
initial_paranoid=
cleanup_qualification() {
  if [[ -n "$initial_paranoid" ]]; then
    sudo -n /usr/sbin/sysctl -q -w "kernel.perf_event_paranoid=$initial_paranoid" || exit 1
  fi
  rm -rf "$tmp"
}
trap cleanup_qualification EXIT
if [[ '${{ matrix.suite }}' != smoke ]]; then
  check_task_clock() {
    python3 -I -B -S scripts/benchlib/tree_clock.py --check
  }
  if ! check_task_clock; then
    [[ "$RUNNER_ENVIRONMENT" == github-hosted && "$GITHUB_JOB" == qualify ]]
    previous="$(</proc/sys/kernel/perf_event_paranoid)"
    [[ "$previous" =~ ^[2-9]$ ]]
    initial_paranoid="$previous"
    echo 'Task clock unavailable with the hosted image defaults. Enabling per-process counters for this suite.'
    sudo -n /usr/sbin/sysctl -q -w kernel.perf_event_paranoid=1
    check_task_clock || { echo '::error::Inherited task clock unavailable' >&2; exit 1; }
  fi
fi
python3 -B scripts/qualification/gate/verify.py preflight \
  --arch "$ARCH" --suite ${{ matrix.suite }} --report "$tmp/report.json"
preflight_sha256="$(sha256sum < "$tmp/preflight.json" | cut -d ' ' -f 1)"
env -u GITHUB_OUTPUT -u GITHUB_ENV -u GITHUB_PATH -u GITHUB_STEP_SUMMARY -u GITHUB_STATE -u GATE_NEEDS \
  -u PASEO_QUALIFICATION_NODE_MODULES \
  python3 -B scripts/qualification/${{ matrix.suite }}/run.py \
  --archive "$RUNNER_TEMP/candidate-input/rust-paseo-linux-$ARCH.tar.gz" --sha "$GITHUB_SHA" \
  --target "$ARCH-unknown-linux-gnu" --out "$tmp/report.json" >/dev/null 2>&1 || {
  status=$?
  if ! GATE_PREFLIGHT_SHA256="$preflight_sha256" python3 -B scripts/qualification/gate/failure.py \
    --arch "$ARCH" --suite ${{ matrix.suite }} \
    --report "$tmp/report.json" --status "$status" 2>/dev/null; then
    echo "::error::$ARCH/${{ matrix.suite }} failed (exit $status) diagnostics unavailable"
  fi
  exit "$status"
}
receipt="$(mktemp "$tmp/check-report.XXXXXXXX")"
GITHUB_OUTPUT="$receipt" GATE_PREFLIGHT_SHA256="$preflight_sha256" python3 -B scripts/qualification/gate/verify.py check-report \
  --arch "$ARCH" --suite ${{ matrix.suite }} --report "$tmp/report.json"
evidence="$RUNNER_TEMP/evidence.json"
if [[ ! -f "$evidence" || -L "$evidence" || ! -s "$evidence" ]]; then
  echo '::error::Missing or unsafe qualification evidence' >&2
  exit 1
fi
digest="$(sha256sum < "$evidence" | cut -d ' ' -f 1)"
expected="checks_${ARCH}_${{ matrix.suite }}=$digest"
if [[ ! -f "$receipt" || -L "$receipt" || ! "$digest" =~ ^[0-9a-f]{64}$ ]] ||
   ! cmp -s "$receipt" - <<< "$expected"; then
  echo '::error::Missing or mismatched qualification receipt' >&2
  exit 1
fi
printf '%s\n' "$expected" >> "$GITHUB_OUTPUT"'''

AUDIT = r'''set -euo pipefail
source_dir="$(mktemp -d "$RUNNER_TEMP/audit-source.XXXXXXXX")"
trap 'rm -rf "$source_dir"' EXIT
source_receipt="$source_dir/result.json"
python3 -B scripts/qualification/gate/verify.py verify-audit-sources --source-result "$source_receipt"
if [[ ! -f "$source_receipt" || -L "$source_receipt" ]] ||
   ! printf '{"argv":["verify-audit-sources"],"sha":"%s"}\n' "$GITHUB_SHA" | cmp -s "$source_receipt" -; then
  echo '::error::Incomplete source audit or checkout differs from trigger' >&2
  exit 1
fi
python3 -m venv "$RUNNER_TEMP/audit"
"$RUNNER_TEMP/audit/bin/python3" -m pip --isolated install --index-url https://pypi.org/simple --only-binary=:all: -r scripts/qualification/gate/requirements.txt
"$RUNNER_TEMP/audit/bin/python3" -B scripts/qualification/gate/verify.py verify --locked-yaml'''


def source_steps(doc: dict):
    """Select only the source commands from the already validated workflow."""
    jobs = doc["jobs"]
    # Never run the rest of the build audit (venv, pip, wiring self-tests).
    audit, = (line for line in jobs["build"]["steps"][2]["run"].splitlines() if line.startswith(GATE + " "))
    # The replay supplies its own receipt path instead of a Shell variable.
    yield "audit", audit.removesuffix(' --source-result "$source_receipt"')
    for suite in SUITES:
        yield suite, jobs["qualify"]["steps"][1]["run"].replace(SUITE, suite)
    for job in ("admit", "publish"):
        yield job, jobs[job]["steps"][1]["run"]


def run_tests(report: Path) -> None:
    """Run in the audit interpreter, separate from the caller checking the planned IDs."""
    directory = Path(__file__).resolve().parent
    passed = set()

    class WiringResult(unittest.TextTestResult):
        def startTest(self, test):
            # Check the bound method after discovery. A generator or coroutine
            # can return to unittest without executing a single assertion.
            method = getattr(test, test._testMethodName)
            require(not (inspect.isgeneratorfunction(method) or inspect.isasyncgenfunction(method)
                         or inspect.iscoroutinefunction(method)), f"expected synchronous wiring test: {test.id()}")
            super().startTest(test)

        def addSuccess(self, test):
            passed.add(test.id())
            super().addSuccess(test)

    tests = unittest.TestLoader().discover(str(directory), pattern="test_*.py")
    discovered = tests.countTestCases()
    result = unittest.TextTestRunner(verbosity=2, buffer=True, resultclass=WiringResult).run(tests)
    require(result.wasSuccessful() and not result.skipped and not result.expectedFailures
            and len(passed) == result.testsRun == discovered,
            f"incomplete wiring tests: {len(passed)} passed, {len(result.skipped)} skipped, "
            f"{result.testsRun} executed, {discovered} discovered")
    write_record(report, {"passed": sorted(passed)})


if __name__ == "__main__":
    try:
        run_tests(Path(sys.argv[1]))
    except SystemExit:
        sys.exit("incomplete wiring tests: runner exited early")
    except GateError as error:
        sys.exit(str(error))
