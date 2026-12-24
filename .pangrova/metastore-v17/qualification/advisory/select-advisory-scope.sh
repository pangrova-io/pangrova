#!/usr/bin/env bash
set -euo pipefail
actual="$(git rev-parse HEAD)"
[[ "$EXPECTED_SHA" =~ ^[0-9a-f]{40}$ ]]
test "$actual" = "$EXPECTED_SHA"
echo "tested-sha=$actual" >> "$GITHUB_OUTPUT"
if [[ "$EVENT_NAME" == pull_request && "$EVENT_ACTION" == synchronize ]]; then
  [[ "$BEFORE_SHA" =~ ^[0-9a-f]{40}$ ]]
  git cat-file -e "$BEFORE_SHA^{commit}"
  status=0
  git diff --quiet "$BEFORE_SHA" "$actual" -- \
    .pangrova/metastore-v17/qualification/rust/Cargo.lock \
    .pangrova/metastore-v17/qualification/advisory \
    .github/workflows/metastore-r0-rust-advisory.yml || status=$?
  case "$status" in
    0) echo "selected=false" >> "$GITHUB_OUTPUT"
       echo "R0 advisory scope and lock unchanged: no new advisory qualification issued."
       exit 0 ;;
    1) ;;
    *) exit "$status" ;;
  esac
fi
echo "selected=true" >> "$GITHUB_OUTPUT"
