#!/usr/bin/env bash
set -euo pipefail

build_sha=${1:?expected the artifact source commit}
main_ref=${2:?expected the current main commit}

if [[ ! "$build_sha" =~ ^[0-9a-f]{40}$ ]]; then
  echo 'Expected an exact 40-character artifact commit SHA.' >&2
  exit 2
fi
build_commit=$(git rev-parse --verify "$build_sha^{commit}")
main_commit=$(git rev-parse --verify "$main_ref^{commit}")
if ! git merge-base --is-ancestor "$build_commit" "$main_commit"; then
  echo 'Artifact source is not an ancestor of current main; refusing to deploy.' >&2
  exit 2
fi

# Keep in sync with the Pages push trigger and all generated site inputs.
# A newer code-only commit does not invalidate the artifact.
paths=(README.md docs website .github/actions/verify-website .github/workflows/deploy-website.yml)
if git diff --quiet "$build_commit" "$main_commit" -- "${paths[@]}"; then
  echo 'publish=true'
else
  status=$?
  if (( status != 1 )); then
    echo "Could not compare website publication inputs (git exit $status)." >&2
    exit "$status"
  fi
  echo "Skipping superseded Pages artifact $build_commit; current main is $main_commit." >&2
  echo 'publish=false'
fi
