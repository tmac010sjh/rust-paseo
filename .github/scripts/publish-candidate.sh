#!/usr/bin/env bash
# Called only from the serialized publish job, after both native gates.
set -euo pipefail
cd "$(dirname "$0")/../.."
[[ "$(git rev-parse HEAD)" == "$GITHUB_SHA" ]]
git merge-base --is-ancestor "$GITHUB_SHA" origin/main

# Resolve the actual tag, not the release's possibly symbolic target_commitish.
# An older run finishing late must never supersede a newer approved release.
latest=$(gh api "repos/$GITHUB_REPOSITORY/releases/latest" --jq .tag_name)
latest_sha=$(git rev-parse --verify "refs/tags/$latest^{commit}")
if [[ "$latest_sha" == "$GITHUB_SHA" ]]; then
  echo 'This commit is already published.'
  exit 0
fi
git merge-base --is-ancestor "$latest_sha" "$GITHUB_SHA"
metadata=$(python3 .github/scripts/resolve_release_version.py \
  --github-repo "$GITHUB_REPOSITORY" --ref-type "$GITHUB_REF_TYPE" \
  --ref-name "$GITHUB_REF_NAME" --sha "$GITHUB_SHA" --latest-sha "$latest_sha")
tag=$(jq -er .tag <<<"$metadata")
[[ "$tag" =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]]
[[ "$(printf '%s\n' "$latest" "$tag" | sort -V | tail -1)" == "$tag" && "$latest" != "$tag" ]]
if git show-ref --quiet --verify "refs/tags/$tag"; then
  [[ "$(git rev-parse "refs/tags/$tag^{commit}")" == "$GITHUB_SHA" ]]
fi
python3 .github/scripts/generate_release_notes.py --github-repo "$GITHUB_REPOSITORY" \
  --tag "$tag" --sha "$GITHUB_SHA" --output dist/RELEASE_NOTES.md
# gh uploads all named assets to a draft before making the release public.
gh release create "$tag" --target "$GITHUB_SHA" --title "rust-paseo $tag" \
  --notes-file dist/RELEASE_NOTES.md --latest \
  dist/rust-paseo-linux-{x86_64,aarch64}.tar.gz dist/release-manifest.json \
  dist/BUILD_REPORT.json dist/SHA256SUMS
